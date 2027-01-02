"""
Backend backups HTTP API, TaskEngine settlement, restore, schedules, and retention pruning.
"""

from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from compute_support import PROJECT, World, adopt_body, build_world, key
from harness import LocalBackend
from libvirtpy.rpc.errors import LibvirtError
from libvirtpy.xml.capabilities import Capabilities
from provision_support import KVM
from sqlalchemy import update

from virtbyte_agent.integrations.backup_store import BackupStore
from virtbyte_agent.services import recovery
from virtbyte_agent.services.commands import CommandExecutor, CommandPolicy, GuestHandlers
from virtbyte_agent.services.lifecycle import Lifecycle, LifecyclePermissions, LifecyclePolicy, LifecycleStores
from virtbyte_backend.models import ManagedVm, Node, Project, StoragePool, VirtualDisk, VmBackup
from virtbyte_backend.services.admission import Admission
from virtbyte_backend.services.backups import BackupService
from virtbyte_backend.services.compute import ComputeService
from virtbyte_backend.services.management import ManagementService
from virtbyte_backend.services.provisioning import ProvisioningService
from virtbyte_backend.services.provisioning.placement import PlacementPolicy
from virtbyte_backend.workers.tasks import TaskEngine, TaskEngineOptions
from virtbyte_contracts.agent import (
    CAPABILITY_BACKUP,
    CAPABILITY_BACKUP_RECOVERY,
    CAPABILITY_GUEST_AGENT,
    CAPABILITY_VM_ACTIONS,
)

type Json = dict[str, Any]
BASE = f"/api/v1/projects/{PROJECT}"
POOL_UUID = UUID("44444444-4444-4444-4444-444444444444")


class _MemReadStream:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload
        self._offset = 0

    async def read(self, n: int) -> bytes:
        chunk = self._payload[self._offset : self._offset + n]
        self._offset += len(chunk)
        return chunk

    async def close(self) -> None:
        return None


class _MemWriteStream:
    def __init__(self, volumes: dict[str, bytes], name: str) -> None:
        self._buf = bytearray()
        self._volumes = volumes
        self._name = name

    async def write(self, chunk: bytes) -> None:
        self._buf.extend(chunk)

    async def close(self) -> None:
        self._volumes[self._name] = bytes(self._buf)


@pytest.fixture
async def world(local: LocalBackend, tmp_path: Path) -> AsyncIterator[World]:
    built = await build_world(local, tmp_path)
    yield built
    built.journal.close()


async def _prepare_backup_vm(world: World, tmp_path: Path) -> tuple[Json, dict[str, bytes], BackupStore]:
    """
    Create a stopped provisioned VM wired with a ``BackupStore``-enabled loopback agent.

    :param world: active test world.
    :param tmp_path: temp directory for host backup store.
    """
    await world.local.post(f"{BASE}/vms", adopt_body(world), key())
    await world.engine.run_once()
    vm: Json = (await world.local.browser.get(f"{BASE}/vms")).json()["items"][0]
    vm_id = UUID(vm["id"])
    root_vol = f"virtbyte-{vm_id}-root.qcow2"
    volumes: dict[str, bytes] = {root_vol: b"initial-disk-image-bytes" * 16}

    async def fake_download(_pool: object, volume: object, *_args: object, **_kwargs: object) -> _MemReadStream:
        return _MemReadStream(volumes[str(volume)])

    async def fake_upload(_pool: object, volume: object, *_args: object, **_kwargs: object) -> _MemWriteStream:
        return _MemWriteStream(volumes, str(volume))

    world.libvirt.download_pool_volume = fake_download  # type: ignore[assignment]
    world.libvirt.upload_pool_volume = fake_upload  # type: ignore[assignment]

    store = BackupStore(tmp_path / "backups")
    lifecycle = Lifecycle(
        world.libvirt,
        LifecyclePolicy(frozenset({POOL_UUID}), LifecyclePermissions(allow_delete=True, allow_cleanup=True)),
        stores=LifecycleStores(backup_store=store, allow_guest_agent=True),
    )
    executor = CommandExecutor(
        world.libvirt,
        world.journal,
        CommandPolicy(world.node_id, shutdown_wait=0.05),
        GuestHandlers(lifecycle=lifecycle),
    )
    world.agents.executor = executor
    world.engine = TaskEngine(
        world.local.services.database,
        world.agents,
        TaskEngineOptions(world.local.clock, interval=1, concurrency=4, jitter=lambda: 1.0),
    )

    pool_id = uuid4()
    async with world.local.services.database.transaction() as session:
        await session.execute(
            update(Node).where(Node.id == world.node_id).values(capabilities=[CAPABILITY_VM_ACTIONS, CAPABILITY_BACKUP])
        )
        session.add(
            StoragePool(
                id=pool_id,
                node_id=world.node_id,
                pool_uuid=POOL_UUID,
                name="default",
                type="dir",
                state="running",
                capacity_bytes=20 << 30,
                allocation_bytes=2 << 30,
                available_bytes=18 << 30,
                first_seen_at=world.local.services.clock(),
            )
        )
        await session.flush()
        session.add(
            VirtualDisk(
                project_id=PROJECT,
                vm_id=vm_id,
                origin_vm_id=vm_id,
                pool_id=pool_id,
                volume_name=root_vol,
                role="root",
                slot=0,
                capacity_bytes=1 << 30,
                state="READY",
            )
        )
        await session.execute(update(ManagedVm).where(ManagedVm.id == vm_id).values(origin="provisioned"))
    return vm, volumes, store


async def _prepare_recovery(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Json, str, BackupStore]:
    """
    Prepare an approved host, a finished backup and an independent destination pool.

    :param world: Test backend and agent.
    :param tmp_path: Temporary backup store.
    :param monkeypatch: Test libvirt adapters.
    """
    vm, _, store = await _prepare_backup_vm(world, tmp_path)
    pool = await world.libvirt.define_pool(
        f"<pool type='dir'><name>default</name><uuid>{POOL_UUID}</uuid><target><path>/pool</path></target></pool>"
    )
    await world.libvirt.start_pool(pool)
    monkeypatch.setattr(world.libvirt, "is_pool_active", AsyncMock(return_value=True))
    monkeypatch.setattr(
        world.libvirt, "get_capabilities", AsyncMock(return_value=Capabilities.from_xml(KVM.format(kvm="kvm")))
    )
    monkeypatch.setattr(
        world.libvirt, "get_pool_volume_path", AsyncMock(side_effect=lambda _pool, name: f"/pool/{name}")
    )
    async with world.local.services.database.transaction() as session:
        node = await session.get(Node, world.node_id)
        assert node is not None
        node.capabilities = [*node.capabilities, CAPABILITY_BACKUP_RECOVERY, CAPABILITY_GUEST_AGENT]
        node.host = {**(node.host or {}), "memory_total_bytes": 16 << 30}
        node.hypervisor = {**(node.hypervisor or {}), "kvm_supported": True}

    url = f"{BASE}/vms/{vm['id']}/backups"
    created = await world.local.post(url, {"name": "nightly", "expected_generation": vm["generation"]}, key())
    assert created.status_code == 202, created.text
    await world.engine.run_once()
    current = (await world.local.browser.get(f"{BASE}/vms/{vm['id']}")).json()
    return current, f"{url}/{created.json()['backup_id']}/recover", store


async def test_recovery_is_isolated_and_idempotent(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Restore fresh disks and a new identity, leaving the source generation and guest untouched.
    """
    vm, url, _ = await _prepare_recovery(world, tmp_path, monkeypatch)
    body = {"name": "recovered", "expected_generation": vm["generation"]}
    idem = key()
    accepted = await world.local.post(url, body, idem)
    assert accepted.status_code == 202, accepted.text
    replay = await world.local.post(url, body, idem)
    assert replay.json()["replayed"] and replay.json()["vm_id"] == accepted.json()["vm_id"]
    assert (await world.local.post(url, body, key())).status_code == 409
    await world.engine.run_once()
    task = (await world.local.browser.get(accepted.json()["task_url"])).json()
    assert task["status"] == "SUCCEEDED", task
    new_id = accepted.json()["vm_id"]
    assert new_id != vm["id"]
    guest = await world.libvirt.lookup_domain(world.agents.calls[-1].libvirt_uuid)
    assert guest.name == "recovered"
    assert guest.devices is not None and not guest.devices.interfaces
    assert await world.libvirt.get_domain_state(guest) == 5
    assert await world.libvirt.lookup_pool_volume(POOL_UUID, f"virtbyte-{new_id}-root.qcow2")
    original = (await world.local.browser.get(f"{BASE}/vms/{vm['id']}")).json()
    assert original["generation"] == vm["generation"]


@pytest.mark.parametrize("agent_ready", [True, False])
async def test_drill_reports_guest_agent_and_cleans_up(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, agent_ready: bool
) -> None:
    """
    Distinguish a booted VM from an answering guest agent and remove either temporary guest.
    """
    vm, url, _ = await _prepare_recovery(world, tmp_path, monkeypatch)
    probe = AsyncMock(return_value={}) if agent_ready else AsyncMock(side_effect=LibvirtError("agent unavailable"))
    monkeypatch.setattr(world.libvirt, "get_domain_guest_info", probe)
    monkeypatch.setattr(recovery, "PROBE_SECONDS", 0.05)
    accepted = await world.local.post(url, {"drill": True, "expected_generation": vm["generation"]}, key())
    assert accepted.status_code == 202, accepted.text
    await world.engine.run_once()
    task = (await world.local.browser.get(accepted.json()["task_url"])).json()
    assert task["status"] == ("SUCCEEDED" if agent_ready else "FAILED"), task
    backup = (await world.local.browser.get(f"{BASE}/vms/{vm['id']}/backups")).json()[0]
    assert backup["state"] == "READY"
    report = backup["last_drill"]
    assert report["archive_verified"] and report["booted"]
    assert report["guest_agent"] == agent_ready
    assert report["elapsed_ms"] >= 0
    assert len(await world.libvirt.list_domains()) == 1
    assert not await world.libvirt.list_pool_volumes(POOL_UUID)
    assert len((await world.local.browser.get(f"{BASE}/vms")).json()["items"]) == 1


async def test_drill_retries_cleanup_without_booting_twice(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Recover the saved report after the temporary guest was removed but volume deletion failed.
    """
    vm, url, _ = await _prepare_recovery(world, tmp_path, monkeypatch)
    probe = AsyncMock(return_value={})
    monkeypatch.setattr(world.libvirt, "get_domain_guest_info", probe)
    delete = world.libvirt.delete_pool_volume
    monkeypatch.setattr(world.libvirt, "delete_pool_volume", AsyncMock(side_effect=LibvirtError("pool busy")))
    accepted = await world.local.post(url, {"drill": True, "expected_generation": vm["generation"]}, key())
    assert accepted.status_code == 202, accepted.text
    await world.engine.run_once()
    task = (await world.local.browser.get(accepted.json()["task_url"])).json()
    assert task["status"] == "WAITING"
    assert len(await world.libvirt.list_domains()) == 1
    assert await world.libvirt.list_pool_volumes(POOL_UUID)
    backup = (await world.local.browser.get(f"{BASE}/vms/{vm['id']}/backups")).json()[0]
    assert backup["state"] == "RESTORING" and backup["last_drill"] is None

    monkeypatch.setattr(world.libvirt, "delete_pool_volume", delete)
    world.local.clock.advance(timedelta(seconds=61))
    await world.engine.run_once()
    task = (await world.local.browser.get(accepted.json()["task_url"])).json()
    assert task["status"] == "SUCCEEDED", task
    assert not await world.libvirt.list_pool_volumes(POOL_UUID)
    probe.assert_awaited_once()
    backup = (await world.local.browser.get(f"{BASE}/vms/{vm['id']}/backups")).json()[0]
    assert backup["last_drill"]["guest_agent"] is True


async def test_recovery_refuses_unsafe_targets_before_reservation(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Reject malformed modes, stale generations, colliding names and insufficient storage.
    """
    vm, url, _ = await _prepare_recovery(world, tmp_path, monkeypatch)
    body = {"name": "recovered", "expected_generation": vm["generation"]}
    assert (await world.local.post(url, {**body, "drill": True}, key())).status_code == 422
    assert (await world.local.post(url, {**body, "expected_generation": 1}, key())).status_code == 409
    assert (await world.local.post(url, {**body, "name": vm["name"]}, key())).status_code == 409
    async with world.local.services.database.transaction() as session:
        await session.execute(update(StoragePool).values(available_bytes=1))
    refused = await world.local.post(url, body, key())
    assert refused.status_code == 409 and "space" in refused.text
    assert len((await world.local.browser.get(f"{BASE}/vms")).json()["items"]) == 1
    assert not await world.libvirt.list_pool_volumes(POOL_UUID)


async def test_corrupt_backup_drill_never_allocates(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Reject damaged archives before creating any volume or booting a guest.
    """
    vm, url, store = await _prepare_recovery(world, tmp_path, monkeypatch)
    backup = (await world.local.browser.get(f"{BASE}/vms/{vm['id']}/backups")).json()[0]
    (store.directory_for(UUID(backup["id"])) / f"virtbyte-{vm['id']}-root.qcow2").write_bytes(b"bad")
    accepted = await world.local.post(url, {"drill": True, "expected_generation": vm["generation"]}, key())
    assert accepted.status_code == 202, accepted.text
    await world.engine.run_once()
    report = (await world.local.browser.get(f"{BASE}/vms/{vm['id']}/backups")).json()[0]["last_drill"]
    assert not report["archive_verified"] and not report["booted"] and not report["guest_agent"]
    assert not await world.libvirt.list_pool_volumes(POOL_UUID)
    assert len(await world.libvirt.list_domains()) == 1


async def test_backup_create_restore_and_delete_round_trip(world: World, tmp_path: Path) -> None:
    vm, volumes, store = await _prepare_backup_vm(world, tmp_path)
    vm_id = vm["id"]
    root_vol = f"virtbyte-{vm_id}-root.qcow2"
    original_bytes = volumes[root_vol]

    idem = key()
    created = await world.local.post(
        f"{BASE}/vms/{vm_id}/backups",
        {"name": "nightly-snap", "expected_generation": vm["generation"]},
        idem,
    )
    replay = await world.local.post(
        f"{BASE}/vms/{vm_id}/backups",
        {"name": "nightly-snap", "expected_generation": vm["generation"]},
        idem,
    )
    assert created.status_code == 202 and replay.status_code == 202
    assert replay.json()["replayed"] is True

    await world.engine.run_once()

    listed = (await world.local.browser.get(f"{BASE}/vms/{vm_id}/backups")).json()
    assert len(listed) == 1
    backup = listed[0]
    assert backup["state"] == "READY"
    assert backup["size_bytes"] == len(original_bytes)
    assert root_vol in backup["checksums"]

    volumes[root_vol] = b"overwritten-bytes"
    vm_now = (await world.local.browser.get(f"{BASE}/vms/{vm_id}")).json()

    wrong_confirm = await world.local.post(
        f"{BASE}/vms/{vm_id}/backups/{backup['id']}/restore",
        {"confirmation_name": "wrong", "expected_generation": vm_now["generation"]},
        key(),
    )
    assert wrong_confirm.status_code == 422

    restored = await world.local.post(
        f"{BASE}/vms/{vm_id}/backups/{backup['id']}/restore",
        {"confirmation_name": "nightly-snap", "expected_generation": vm_now["generation"]},
        key(),
    )
    assert restored.status_code == 202
    await world.engine.run_once()
    assert volumes[root_vol] == original_bytes

    vm_after = (await world.local.browser.get(f"{BASE}/vms/{vm_id}")).json()
    deleted = await world.local.post(
        f"{BASE}/vms/{vm_id}/backups/{backup['id']}/delete",
        {"expected_generation": vm_after["generation"]},
        key(),
    )
    assert deleted.status_code == 202
    await world.engine.run_once()

    assert (await world.local.browser.get(f"{BASE}/vms/{vm_id}/backups")).json() == []
    assert not store.directory_for(UUID(backup["id"])).exists()


async def test_backup_schedule_trigger_and_retention_pruning(world: World, tmp_path: Path) -> None:
    vm, _, _ = await _prepare_backup_vm(world, tmp_path)
    vm_id = vm["id"]

    bad_cron = await world.local.post(
        f"{BASE}/vms/{vm_id}/backup-schedules",
        {"name": "bad", "cron_expr": "99 99 * * *", "retention_count": 2},
    )
    assert bad_cron.status_code == 422

    sched_resp = await world.local.post(
        f"{BASE}/vms/{vm_id}/backup-schedules",
        {"name": "daily", "cron_expr": "0 * * * *", "retention_count": 2},
    )
    assert sched_resp.status_code == 201
    sched_id = UUID(sched_resp.json()["id"])

    # Seed 2 older READY backups tied to schedule
    now = world.local.services.clock()
    async with world.local.services.database.transaction() as session:
        for idx in range(2):
            session.add(
                VmBackup(
                    project_id=PROJECT,
                    vm_id=UUID(vm_id),
                    node_id=world.node_id,
                    schedule_id=sched_id,
                    name=f"old-{idx}",
                    state="READY",
                    created_at=now - timedelta(hours=3 - idx),
                )
            )

    world.local.clock.advance(timedelta(hours=2))
    queued = await _run_schedule_tick(world)

    assert queued == 1
    await world.engine.run_once()

    backups = (await world.local.browser.get(f"{BASE}/vms/{vm_id}/backups")).json()
    assert len(backups) == 2
    assert any(b["name"].startswith("daily-") and b["state"] == "READY" for b in backups)


async def test_backup_schedules_skip_quota_and_busy_vm_without_partial_records(world: World, tmp_path: Path) -> None:
    vm, _, _ = await _prepare_backup_vm(world, tmp_path)
    vm_id = vm["id"]
    schedule_url = f"{BASE}/vms/{vm_id}/backup-schedules"
    backup_url = f"{BASE}/vms/{vm_id}/backups"
    name = "a" * 128
    for label in (name, "other"):
        response = await world.local.post(schedule_url, {"name": label, "cron_expr": "0 * * * *"})
        assert response.status_code == 201

    async with world.local.services.database.transaction() as session:
        await session.execute(update(Project).where(Project.id == PROJECT).values(max_backup_bytes=0))

    world.local.clock.advance(timedelta(hours=2))
    assert await _run_schedule_tick(world) == 0
    assert (await world.local.browser.get(backup_url)).json() == []

    async with world.local.services.database.transaction() as session:
        await session.execute(update(Project).where(Project.id == PROJECT).values(max_backup_bytes=200 << 30))

    world.local.clock.advance(timedelta(hours=2))
    assert await _run_schedule_tick(world) == 1
    backups = (await world.local.browser.get(backup_url)).json()
    assert len(backups) == 1
    assert len(backups[0]["name"]) == 128
    assert backups[0]["name"].endswith(world.local.clock().strftime("-%Y%m%d-%H%M%S"))
    assert backups[0]["state"] == "QUEUED"

    schedules = (await world.local.browser.get(schedule_url)).json()
    assert all(schedule["last_run_at_unix_ms"] is not None for schedule in schedules)
    assert all(schedule["next_run_at_unix_ms"] > int(world.local.clock().timestamp() * 1000) for schedule in schedules)


async def _run_schedule_tick(world: World) -> int:
    """
    Refresh the host and execute the backup schedule tick in a transaction.

    :param world: backup test world.
    """
    await world.report()
    async with world.local.services.database.transaction() as session:
        await session.execute(
            update(Node).where(Node.id == world.node_id).values(capabilities=[CAPABILITY_VM_ACTIONS, CAPABILITY_BACKUP])
        )
        policy = world.local.app.state.policy
        clock = world.local.app.state.clock
        admission = Admission(session, policy, clock)
        mgmt = ManagementService(
            session,
            admission,
            ComputeService(session, admission, policy, clock),
            ProvisioningService(session, admission, PlacementPolicy(policy, True), clock),
            clock,
        )
        return await BackupService(session, admission, mgmt, clock).run_due_schedules()
