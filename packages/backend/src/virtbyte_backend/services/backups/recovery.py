"""
Admission for isolated recoveries on the host that holds the backup.
"""

from uuid import UUID, uuid4

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from virtbyte_backend.domain.clock import Clock
from virtbyte_backend.domain.compute import fingerprint, hardware_sizing_refusal
from virtbyte_backend.domain.operation_context import CreationContext
from virtbyte_backend.domain.placement import SUPPORTED_POOL_TYPES, resize_refusal
from virtbyte_backend.domain.task_intent import TaskIntent
from virtbyte_backend.domain.task_request import TaskRequest, VmReservation
from virtbyte_backend.domain.vm_ref import VmRef
from virtbyte_backend.errors import BackupNotFoundError, BackupStateError, PlacementRefusedError
from virtbyte_backend.models import ManagedVm, Node, VirtualDisk, VmBackup
from virtbyte_backend.repositories.backups import BackupRepository
from virtbyte_backend.repositories.nodes import NodeRepository
from virtbyte_backend.repositories.storage import StorageRepository
from virtbyte_backend.repositories.storage_ops import StorageOpsRepository
from virtbyte_backend.repositories.tasks import new_task
from virtbyte_backend.repositories.vms import ManagedVmRepository
from virtbyte_backend.schemas.backups import BackupAccepted, BackupRecovery
from virtbyte_backend.services.admission import Admission, require_current
from virtbyte_backend.services.provisioning.facts import PlacementFacts
from virtbyte_backend.services.provisioning.placement import PlacementPolicy
from virtbyte_contracts.agent import CAPABILITY_BACKUP_RECOVERY, CAPABILITY_GUEST_AGENT
from virtbyte_contracts.commands import BackupDiskSpec, BackupRecoverySpec, CommandKind

__all__ = ["RecoveryCoordinator"]

MIB = 1 << 20


class RecoveryCoordinator:
    """
    Reserve independent recovery resources and record one durable task.
    """

    def __init__(self, session: AsyncSession, admission: Admission, policy: PlacementPolicy, clock: Clock) -> None:
        """
        Bind recovery to the request transaction.

        :param session: Request database session.
        :param admission: Shared locking, quota and idempotency checks.
        :param policy: Host freshness and virtualization requirements.
        :param clock: Current time.
        """
        self._admission = admission
        self._clock = clock
        self._policy = policy

        self._backups = BackupRepository(session)
        self._nodes = NodeRepository(session)
        self._vms = ManagedVmRepository(session)
        self._storage = StorageRepository(session)

        self._pools = StorageOpsRepository(session)
        self._facts = PlacementFacts(self._vms, self._storage, policy.freshness, clock)

    async def recover(
        self,
        source: VmRef,
        backup_id: UUID,
        body: BackupRecovery,
        *,
        context: CreationContext,
    ) -> BackupAccepted:
        """
        Queue recovery without advancing the source VM generation or changing its disks.

        :param source: VM owning the archive.
        :param backup_id: Selected backup.
        :param body: Recovery mode and source generation.
        :param context: Actor and idempotency key.
        """
        project = await self._admission.lock_project(source.project_id)
        vm = await self._admission.lock_vm(source.project_id, source.vm_id)

        request = TaskRequest(context, "backup.recover", fingerprint(source=source.vm_id, backup=backup_id, body=body))
        known = await self._admission.replayed(project.id, request)
        if known is not None:
            return BackupAccepted.for_backup(known, backup_id, replayed=True)

        require_current(vm, body.expected_generation)
        backup = await self._backups.lock(project.id, vm.id, backup_id)
        if backup is None:
            raise BackupNotFoundError(str(backup_id))

        if backup.state != "READY" or vm.deleted_at is not None:
            raise BackupStateError("recovery requires a ready backup of a live VM record")

        spec = _spec(backup, body)
        node = await self._host(backup.node_id, spec)
        reservation = VmReservation(spec.vcpus, spec.memory_mib * MIB, sum(d.size_bytes or 0 for d in spec.disks))
        await self._admission.require_quota(project, reservation, owner_user_id=context.owner_user_id)

        target = ManagedVm(
            project_id=project.id,
            owner_user_id=context.owner_user_id,
            node_id=node.id,
            libvirt_uuid=uuid4(),
            name=spec.name,
            vcpus=spec.vcpus,
            memory_bytes=reservation.memory_bytes,
            hardware=spec.hardware.model_dump(mode="json"),
            origin="provisioned",
            desired_power="stopped",
        )
        await self._vms.add(target)
        await self._reserve_disks(target, spec)

        backup.state = "RESTORING"

        task = new_task(target, node, TaskIntent(CommandKind.BACKUP_RECOVER, spec), self._clock())
        await self._admission.add_task(task)
        self._admission.record(
            task, request, {"source_vm_id": str(vm.id), "backup_id": str(backup.id), "drill": body.drill}
        )
        return BackupAccepted.for_backup(task, backup.id, replayed=False)

    async def _host(self, node_id: UUID, spec: BackupRecoverySpec) -> Node:
        """
        Lock the archive host and check its capabilities, name and compute capacity.

        :param node_id: Host holding the backup.
        :param spec: Recovery layout.
        """
        await self._nodes.lock_many([node_id])
        node = await self._admission.ready_node(node_id, CommandKind.BACKUP_RECOVER, CAPABILITY_BACKUP_RECOVERY)

        if spec.drill and CAPABILITY_GUEST_AGENT not in node.capabilities:
            raise PlacementRefusedError("recovery drills require guest agent access on the backup host")

        host = await self._facts.host_facts(node)
        if spec.name in host.names_in_use:
            raise PlacementRefusedError("the VM name is already in use on this host")

        if self._policy.require_kvm and not host.kvm:
            raise PlacementRefusedError("the backup host does not offer KVM")

        if refusal := resize_refusal(host, spec.vcpus, spec.memory_mib * MIB):
            raise PlacementRefusedError(refusal)

        return node

    async def _reserve_disks(self, vm: ManagedVm, spec: BackupRecoverySpec) -> None:
        """
        Reserve fresh volumes on the recorded pools, checking cumulative capacity per pool.

        :param vm: New VM identity.
        :param spec: Backup disks in guest order.
        """
        rows = []
        requested: dict[UUID, int] = {}
        for disk in spec.disks:
            pool = await self._pools.find_node_by_pool_uuid(vm.node_id, disk.storage_pool_uuid)
            if pool is None or pool.type not in SUPPORTED_POOL_TYPES:
                raise PlacementRefusedError("the original pool is unavailable on the backup host")

            capacity = disk.size_bytes or 0
            requested[pool.id] = requested.get(pool.id, 0) + capacity
            reserved = await self._storage.reserved_bytes(pool.id)
            if reserved + requested[pool.id] > pool.available_bytes:
                raise PlacementRefusedError("insufficient free space on the recovery pool")

            rows.append(_disk_row(vm, pool.id, disk))

        self._storage.add_disks(rows)


def _disk_row(vm: ManagedVm, pool_id: UUID, disk: BackupDiskSpec) -> VirtualDisk:
    """
    Allocate an independent volume identity for a recovered disk.

    :param vm: New VM.
    :param pool_id: Observed pool on the backup host.
    :param disk: Source disk metadata.
    """
    suffix = "root" if disk.role == "root" else f"data{disk.slot}"
    return VirtualDisk(
        project_id=vm.project_id,
        owner_user_id=vm.owner_user_id,
        vm_id=vm.id,
        origin_vm_id=vm.id,
        pool_id=pool_id,
        volume_name=f"virtbyte-{vm.id}-{suffix}.qcow2",
        role=disk.role,
        slot=disk.slot,
        capacity_bytes=disk.size_bytes or 0,
    )


def _spec(backup: VmBackup, body: BackupRecovery) -> BackupRecoverySpec:
    """
    Use captured hardware and disk metadata rather than the current source layout.

    :param backup: Locked backup record.
    :param body: Recovery mode and optional name.
    """
    disks = [{**disk, "sha256": backup.checksums.get(str(disk.get("volume_name")))} for disk in backup.disks]
    try:
        spec = BackupRecoverySpec.model_validate(
            {
                **backup.config,
                "backup_id": backup.id,
                "disks": disks,
                "drill": body.drill,
                "name": body.name or f"drill-{uuid4().hex}",
            }
        )
    except ValidationError as error:
        raise BackupStateError("backup hardware or disk metadata is incomplete or invalid") from error

    if refusal := hardware_sizing_refusal(spec.vcpus, spec.memory_mib, spec.hardware):
        raise BackupStateError(refusal)

    hardware = spec.hardware.model_copy(update={"extra_nics": [], "usb_redirect": False})
    return spec.model_copy(update={"hardware": hardware})
