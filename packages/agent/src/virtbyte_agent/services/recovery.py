"""
Same-host backup recovery and isolated boot drills.
"""

import asyncio
import time
from dataclasses import dataclass
from typing import Final
from uuid import UUID

from libvirtpy.client import AsyncLibvirtClient, DomainState
from libvirtpy.errors import LibvirtPyError
from libvirtpy.rpc.errors import NoStorageVolumeError
from libvirtpy.xml.domain import Domain
from libvirtpy.xml.domain.devices.chardev import Channel, ChannelTarget

from virtbyte_agent.collectors.hypervisor import kvm_supported
from virtbyte_agent.domain.hardware import Layout, Paths, build_domain, validate_layout_hardware, volume_names
from virtbyte_agent.integrations.backup_store import BackupError, BackupStore, VerifiedDisk
from virtbyte_agent.repositories.journal import CommandJournal
from virtbyte_agent.services.guest_storage import find_domain, source_names
from virtbyte_agent.services.provisioner import SUPPORTED_POOL_TYPES, volume_model
from virtbyte_agent.services.responses import done, failed
from virtbyte_contracts.commands import BackupRecoverySpec, CommandRequest, CommandResponse, RecoveryReport
from virtbyte_contracts.observation import VmRuntimeState

__all__ = ["Recovery"]

PROBE_SECONDS: Final = 30.0
UNDEFINE_NVRAM: Final = 4


@dataclass(frozen=True, slots=True)
class _Target:
    """
    Fixed identities for the lifetime of a recovery command.
    """

    request: CommandRequest
    spec: BackupRecoverySpec
    names: list[str]
    started: float


@dataclass(frozen=True, slots=True)
class Recovery:
    """
    Run recovery with journaled allocation and cleanup checkpoints.
    """

    client: AsyncLibvirtClient
    store: BackupStore
    journal: CommandJournal
    pools: frozenset[UUID]
    guest_agent: bool

    async def run(self, request: CommandRequest) -> CommandResponse:
        """
        Reconcile a prior attempt or verify the source and build a new guest.

        :param request: Fenced recovery command.
        """
        spec = request.recovery
        if spec is None or any(d.storage_pool_uuid not in self.pools for d in spec.disks):
            return failed(request, "not-approved", "recovery pool is not approved on this host")
        if error := validate_layout_hardware(spec.vcpus, spec.memory_mib, spec.hardware):
            return failed(request, "invalid-hardware", error)

        target = _Target(request, spec, volume_names(request.vm_id, len(spec.disks) - 1, seed=False), time.monotonic())

        if any(d.volume_name in target.names for d in spec.disks):
            return failed(request, "conflict", "recovery must use fresh disk identities")

        allocated, result = await asyncio.to_thread(self.journal.recovery_progress, request.command_id)
        domain = await find_domain(self.client, request.libvirt_uuid)
        if domain is not None and not _matches(target, domain, allocated):
            return failed(request, "conflict", "recovery identity is already in use")

        if result is not None:
            await self._cleanup(target, domain)
            return result

        if domain is None:
            try:
                domain = await self._restore(target, allocated)
            except BackupError as error:
                if allocated:
                    await self._cleanup(target, None)
                return _failure(target, str(error))

        if not spec.drill:
            if await self.client.get_domain_state(domain) != DomainState.SHUTOFF:
                return failed(request, "conflict", "recovered guest is not stopped")
            return done(request, "recovered", VmRuntimeState.STOPPED)

        result = await self._drill(target, domain)
        await asyncio.to_thread(self.journal.record_recovery, request.command_id, result)
        await self._cleanup(target, domain)
        return result

    async def _restore(self, target: _Target, allocated: bool) -> Domain:
        """
        Validate the entire source before allocating or uploading any target disk.

        :param target: Approved destination identity.
        :param allocated: Whether an earlier delivery reserved these names.
        """
        spec = target.spec
        async with self.store.verified_disks(spec.backup_id, spec.disks) as archives:
            await self._check_targets(target, allocated)
            if not allocated:
                await asyncio.to_thread(self.journal.record_recovery, target.request.command_id)
            else:
                await self._cleanup(target, None)

            paths = [await self._create_volume(disk, name) for disk, name in zip(archives, target.names, strict=True)]
        return await self._define(target, paths)

    async def _define(self, target: _Target, paths: list[str]) -> Domain:
        """
        Define a stopped, network-isolated guest after all transfers have finished.

        :param target: Recovery identity and hardware.
        :param paths: Newly populated volumes in guest order.
        """
        spec = target.spec
        layout = Layout(
            name=spec.name,
            uuid=target.request.libvirt_uuid,
            vcpus=spec.vcpus,
            memory_mib=spec.memory_mib,
            hardware=spec.hardware,
            paths=Paths(root=paths[0], data=paths[1:]),
            network="",
            mac="",
            kvm=await kvm_supported(self.client),
            isolated=True,
        )
        domain = build_domain(layout)
        if domain.devices is not None and self.guest_agent:
            domain.devices.channels.append(
                Channel(type="unix", target=ChannelTarget(type="virtio", name="org.qemu.guest_agent.0"))
            )
        return await self.client.define_domain(domain)

    async def _check_targets(self, target: _Target, allocated: bool) -> None:
        """
        Check pool activity and refuse collisions before recording ownership.

        :param target: Intended VM and volumes.
        :param allocated: Whether this command already reserved the target names.
        """
        for pool_id in {disk.storage_pool_uuid for disk in target.spec.disks}:
            pool = await self.client.lookup_pool(pool_id)
            if str(getattr(pool.type, "value", pool.type)) not in SUPPORTED_POOL_TYPES:
                raise BackupError("unsupported recovery pool type")
            if not await self.client.is_pool_active(pool):
                raise BackupError("recovery pool is inactive")

        if any(domain.name == target.spec.name for domain in await self.client.list_domains()):
            raise BackupError("recovery VM name already exists")
        if allocated:
            return
        for disk, name in zip(target.spec.disks, target.names, strict=True):
            try:
                await self.client.lookup_pool_volume(disk.storage_pool_uuid, name)
            except NoStorageVolumeError:
                continue
            raise BackupError("recovery volume already exists")

    async def _create_volume(self, archive: VerifiedDisk, name: str) -> str:
        """
        Create a new volume and populate it with the verified bytes.

        :param archive: Verified source image.
        :param name: New VM-owned volume name.
        """
        disk = archive.disk
        if disk.size_bytes is None:
            raise BackupError("missing disk capacity")
        await self.client.create_pool_volume(disk.storage_pool_uuid, volume_model(name, disk.size_bytes, "qcow2"))
        await archive.upload(self.client, name)
        return await self.client.get_pool_volume_path(disk.storage_pool_uuid, name)

    async def _drill(self, target: _Target, domain: Domain) -> CommandResponse:
        """
        Boot the isolated guest and wait for an actual guest agent reply.

        :param target: Temporary VM.
        :param domain: Verified guest definition.
        """
        booted = False
        try:
            if await self.client.get_domain_state(domain) == DomainState.SHUTOFF:
                await self.client.start_domain(domain)
            booted = await self.client.get_domain_state(domain) == DomainState.RUNNING
            if not booted:
                return _failure(target, "recovery guest did not enter running state", verified=True)
            async with asyncio.timeout(PROBE_SECONDS):
                # layout-while: Poll until QGA answers or the enclosing timeout expires.
                while True:
                    try:
                        await self.client.get_domain_guest_info(domain)
                        break
                    except LibvirtPyError:
                        await asyncio.sleep(1)
        except (LibvirtPyError, TimeoutError, OSError) as error:
            return _failure(target, str(error) or "guest agent did not respond", verified=True, booted=booted)

        report = RecoveryReport(
            archive_verified=True, booted=True, guest_agent=True, elapsed_ms=_elapsed(target.started)
        )
        return done(target.request, "drill-complete", VmRuntimeState.STOPPED).model_copy(
            update={"recovery_report": report}
        )

    async def _cleanup(self, target: _Target, domain: Domain | None) -> None:
        """
        Remove only the journaled temporary guest and its fresh volumes.

        :param target: Previously reserved identities.
        :param domain: Existing matching guest, if any.
        """
        if domain is not None:
            if await self.client.get_domain_state(domain) != DomainState.SHUTOFF:
                await self.client.destroy_domain(domain)
            await self.client.undefine_domain(domain, flags=UNDEFINE_NVRAM)
            if await find_domain(self.client, target.request.libvirt_uuid) is not None:
                raise OSError("temporary guest removal is unconfirmed")
        for disk, name in zip(target.spec.disks, target.names, strict=True):
            try:
                await self.client.delete_pool_volume(disk.storage_pool_uuid, name)
            except NoStorageVolumeError:
                continue


def _matches(target: _Target, domain: Domain, allocated: bool) -> bool:
    """
    Refuse to reuse or remove a foreign domain on a replay.

    :param target: Expected recovery identity.
    :param domain: Existing domain.
    :param allocated: Journaled allocation marker.
    """
    return bool(
        allocated
        and domain.name == target.spec.name
        and domain.devices is not None
        and not domain.devices.interfaces
        and source_names(domain) == set(target.names)
    )


def _elapsed(started: float) -> int:
    """
    Convert the monotonic duration to milliseconds.

    :param started: Monotonic start time.
    """
    return int((time.monotonic() - started) * 1000)


def _failure(target: _Target, message: str, *, verified: bool = False, booted: bool = False) -> CommandResponse:
    """
    Preserve distinct verification and boot observations on a failed drill.

    :param target: Requested recovery.
    :param message: Reason for the failure.
    :param verified: Whether the archive passed verification.
    :param booted: Whether the guest reached running state.
    """
    response = failed(target.request, "recovery-failed", message[:256])
    if not target.spec.drill:
        return response
    report = RecoveryReport(
        archive_verified=verified,
        booted=booted,
        guest_agent=False,
        elapsed_ms=_elapsed(target.started),
        error=message[:256],
    )
    return response.model_copy(update={"recovery_report": report})
