"""
Agent module tests for Slice 18 backups and Slice 20 host networking/security filters.
"""

import base64
import hashlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import pytest
from libvirtpy.client import AsyncLibvirtClient
from libvirtpy.client.testing import AsyncFakeTransport

from virtbyte_agent.domain.hardware import ExtraInterface, Layout, Paths, build_domain
from virtbyte_agent.integrations.backup_store import BackupError, BackupStore
from virtbyte_agent.integrations.cloudinit import network_config
from virtbyte_agent.lifespan import AgentComponents
from virtbyte_agent.main import create_app
from virtbyte_agent.services.lifecycle import Lifecycle, LifecyclePermissions, LifecyclePolicy, LifecycleStores
from virtbyte_agent.services.networking import HostNetworkService
from virtbyte_contracts.agent import (
    BONDS_PATH,
    CAPABILITY_BACKUP,
    CAPABILITY_NETWORK_ADMIN,
    FLOATING_IPS_PATH,
    NETWORKS_PATH,
    SECURITY_GROUPS_PATH,
)
from virtbyte_contracts.commands import (
    BackupDiskSpec,
    BackupSpec,
    CloudInitNetworkSpec,
    CloudInitSpec,
    CommandKind,
    CommandOutcome,
    CommandRequest,
    HardwareProfile,
)
from virtbyte_contracts.networking import (
    FloatingIpSyncSpec,
    HostBondCreateSpec,
    SecurityGroupSpec,
    SecurityRuleSpec,
    VirtualNetworkCreateSpec,
)

POOL, NODE, PROJECT, VM, GUEST = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()


class _ReadStream:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self._offset = 0

    async def read(self, n: int) -> bytes:
        chunk = self._data[self._offset : self._offset + n]
        self._offset += len(chunk)
        return chunk

    async def close(self) -> None:
        return None


class _WriteStream:
    def __init__(self, target: dict[str, bytes], key: str) -> None:
        self._buf = bytearray()
        self._target = target
        self._key = key

    async def write(self, data: bytes) -> None:
        self._buf.extend(data)

    async def close(self) -> None:
        self._target[self._key] = bytes(self._buf)


class _StreamingFakeClient(AsyncLibvirtClient):
    def __init__(self) -> None:
        super().__init__(AsyncFakeTransport())
        self.volumes: dict[str, bytes] = {}
        self.uploads: list[str] = []

    async def download_pool_volume(  # type: ignore[override]
        self, pool: object, volume: object, offset: int = 0, length: int = 0, *, flags: int = 0
    ) -> _ReadStream:
        return _ReadStream(self.volumes[str(volume)])

    async def upload_pool_volume(  # type: ignore[override]
        self, pool: object, volume: object, offset: int = 0, length: int = 0, *, flags: int = 0
    ) -> _WriteStream:
        self.uploads.append(str(volume))
        return _WriteStream(self.volumes, str(volume))


@pytest.mark.parametrize(
    ("payload", "checksum", "error"),
    [
        (b"bad!", hashlib.sha256(b"data").hexdigest(), "checksum mismatch"),
        (None, hashlib.sha256(b"data").hexdigest(), "is missing"),
        (b"data", None, "missing checksum"),
        (b"", hashlib.sha256(b"").hexdigest(), "is empty"),
        (b"data", hashlib.sha256(b"data").hexdigest(), None),
    ],
)
async def test_restore_validates_all_disks_before_upload(
    tmp_path: Path, payload: bytes | None, checksum: str | None, error: str | None
) -> None:
    """
    Restore both volumes only when the entire disk set passes validation.
    """
    client = _StreamingFakeClient()
    store = BackupStore(tmp_path)
    backup_id = uuid4()
    archive = store.directory_for(backup_id)
    archive.mkdir()
    root = BackupDiskSpec(
        role="root",
        slot=0,
        storage_pool_uuid=POOL,
        volume_name=f"virtbyte-{VM}-root.qcow2",
        sha256=hashlib.sha256(b"root").hexdigest(),
    )
    data = BackupDiskSpec(
        role="data",
        slot=1,
        storage_pool_uuid=POOL,
        volume_name=f"virtbyte-{VM}-data1.qcow2",
        sha256=checksum,
    )
    client.volumes = {root.volume_name: b"original root", data.volume_name: b"original data"}
    original = client.volumes.copy()
    (archive / root.volume_name).write_bytes(b"root")
    if payload is not None:
        (archive / data.volume_name).write_bytes(payload)

    if error is None:
        await store.restore_disks(client, backup_id, [root, data], verify_checksums=True)
        assert client.uploads == [root.volume_name, data.volume_name]
        assert client.volumes == {root.volume_name: b"root", data.volume_name: b"data"}
        return

    with pytest.raises(BackupError, match=error):
        await store.restore_disks(client, backup_id, [root, data], verify_checksums=True)

    assert client.uploads == []
    assert client.volumes == original


async def test_restore_uses_the_verified_file_after_path_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Keep the verified bytes even if an archive name is replaced as upload begins.
    """
    client = _StreamingFakeClient()
    store = BackupStore(tmp_path)
    backup_id = uuid4()
    archive = store.directory_for(backup_id)
    archive.mkdir()
    disk = BackupDiskSpec(
        role="root",
        slot=0,
        storage_pool_uuid=POOL,
        volume_name=f"virtbyte-{VM}-root.qcow2",
        sha256=hashlib.sha256(b"original").hexdigest(),
    )
    path = archive / disk.volume_name
    path.write_bytes(b"original")
    replacement = archive / "replacement"
    replacement.write_bytes(b"tampered")
    upload = client.upload_pool_volume

    async def replace_before_upload(pool: object, volume: object, offset: int, length: int) -> _WriteStream:
        replacement.replace(path)
        return await upload(pool, volume, offset, length)

    monkeypatch.setattr(client, "upload_pool_volume", replace_before_upload)
    await store.restore_disks(client, backup_id, [disk], verify_checksums=True)
    assert client.volumes[disk.volume_name] == b"original"


async def test_restore_requires_an_archive_and_disk_list(tmp_path: Path) -> None:
    """
    Reject empty restore requests and missing backups without writing any volumes.
    """
    client = _StreamingFakeClient()
    store = BackupStore(tmp_path)
    backup_id = uuid4()
    with pytest.raises(BackupError, match="missing on this host"):
        await store.restore_disks(client, backup_id, [], verify_checksums=True)
    store.directory_for(backup_id).mkdir()
    with pytest.raises(BackupError, match="at least one disk"):
        await store.restore_disks(client, backup_id, [], verify_checksums=True)
    assert not client.uploads


async def test_backup_store_and_lifecycle_export_verify_restore_and_delete(tmp_path: Path) -> None:
    client = _StreamingFakeClient()
    root_vol = f"virtbyte-{VM}-root.qcow2"
    raw_bytes = b"qcow2-fake-root-disk-payload" * 32
    client.volumes[root_vol] = raw_bytes

    await client.define_domain(
        f"<domain type='kvm'><name>bvm</name><uuid>{GUEST}</uuid>"
        "<memory unit='MiB'>64</memory><vcpu>1</vcpu><os><type>hvm</type></os></domain>"
    )

    store = BackupStore(tmp_path / "backups")
    lifecycle = Lifecycle(
        client,
        LifecyclePolicy(frozenset({POOL}), LifecyclePermissions(allow_delete=False, allow_cleanup=False)),
        stores=LifecycleStores(backup_store=store),
    )
    assert CAPABILITY_BACKUP in lifecycle.capabilities

    backup_id = uuid4()
    disk = BackupDiskSpec(role="root", slot=0, storage_pool_uuid=POOL, volume_name=root_vol, size_bytes=len(raw_bytes))

    create_req = CommandRequest(
        command_id=uuid4(),
        kind=CommandKind.BACKUP_CREATE,
        node_id=NODE,
        project_id=PROJECT,
        vm_id=VM,
        libvirt_uuid=GUEST,
        generation=1,
        deadline_unix_ms=2_000_000_000_000,
        backup=BackupSpec(backup_id=backup_id, disks=[disk]),
    )
    created = await lifecycle.backup(create_req)

    expected_sha = hashlib.sha256(raw_bytes).hexdigest()
    assert created.outcome is CommandOutcome.SUCCEEDED
    assert created.backup_bytes == len(raw_bytes)
    assert created.backup_checksums == {root_vol: expected_sha}

    client.volumes[root_vol] = b"corrupted"
    restore_req = CommandRequest(
        command_id=uuid4(),
        kind=CommandKind.BACKUP_RESTORE,
        node_id=NODE,
        project_id=PROJECT,
        vm_id=VM,
        libvirt_uuid=GUEST,
        generation=2,
        deadline_unix_ms=2_000_000_000_000,
        backup=BackupSpec(
            backup_id=backup_id,
            disks=[disk.model_copy(update={"sha256": expected_sha})],
            verify_checksums=True,
        ),
    )
    restored = await lifecycle.backup(restore_req)
    assert restored.outcome is CommandOutcome.SUCCEEDED
    assert client.volumes[root_vol] == raw_bytes

    # Tampering archived file triggers fail-closed checksum refusal
    (store.directory_for(backup_id) / root_vol).write_bytes(b"tampered!")
    tampered = await lifecycle.backup(restore_req)
    assert tampered.outcome is CommandOutcome.FAILED
    assert tampered.message is not None and "checksum mismatch" in tampered.message

    delete_req = CommandRequest(
        command_id=uuid4(),
        kind=CommandKind.BACKUP_DELETE,
        node_id=NODE,
        project_id=PROJECT,
        vm_id=VM,
        libvirt_uuid=GUEST,
        generation=3,
        deadline_unix_ms=2_000_000_000_000,
        backup=BackupSpec(backup_id=backup_id, disks=[]),
    )
    deleted = await lifecycle.backup(delete_req)
    assert deleted.outcome is CommandOutcome.SUCCEEDED
    assert not store.directory_for(backup_id).exists()


@asynccontextmanager
async def _networking_app() -> AsyncIterator[tuple[httpx.AsyncClient, AsyncLibvirtClient]]:
    client = AsyncLibvirtClient(AsyncFakeTransport())

    async def open_client() -> AsyncLibvirtClient:
        return client

    app = create_app(open_client, AgentComponents(network_factory=HostNetworkService))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://agent") as http,
    ):
        yield http, client


async def test_agent_network_admin_endpoints_manage_libvirt_networks_and_nwfilters() -> None:
    async with _networking_app() as (http, client):
        obs = await http.get("/v1/observation")
        assert CAPABILITY_NETWORK_ADMIN in obs.json()["capabilities"]

        net_spec = VirtualNetworkCreateSpec(
            name="tenant-net-20",
            forward_mode="nat",
            bridge_name="br-t20",
            vlan_id=20,
            cidr="10.20.0.0/24",
            gateway_ip="10.20.0.1",
            dhcp_start="10.20.0.10",
            dhcp_end="10.20.0.200",
        )
        created = await http.post(NETWORKS_PATH, json=net_spec.model_dump(mode="json"))
        assert created.status_code == 200
        net_uuid = UUID(created.json()["network_uuid"])

        listed = await client.list_networks()
        assert any(n.name == "tenant-net-20" and n.vlan is not None and n.vlan.tags[0].id == 20 for n in listed)

        sg_spec = SecurityGroupSpec(
            name="web-ingress",
            rules=[
                SecurityRuleSpec(
                    direction="in",
                    action="accept",
                    protocol="tcp",
                    port_start=443,
                    port_end=443,
                    cidr="10.0.0.0/8",
                )
            ],
        )
        applied = await http.post(SECURITY_GROUPS_PATH, json=sg_spec.model_dump(mode="json"))
        assert applied.status_code == 200
        assert applied.json() == {"name": "web-ingress"}

        assert any(f.name == "web-ingress" for f in await client.list_nwfilters())

        deleted_net = await http.delete(f"{NETWORKS_PATH}/{net_uuid}")
        deleted_sg = await http.delete(f"{SECURITY_GROUPS_PATH}/web-ingress")
        assert deleted_net.status_code == 204 and deleted_sg.status_code == 204


def test_cloudinit_network_config_and_extra_nic_vlan_and_nwfilter_xml() -> None:
    valid_key = "ssh-ed25519 " + base64.b64encode(b"\x00\x00\x00\x0bssh-ed25519\x00\x00\x00\x20" + bytes(32)).decode()
    ci = CloudInitSpec(
        hostname="web01",
        username="ubuntu",
        ssh_authorized_keys=[valid_key],
        network=CloudInitNetworkSpec(
            dhcp4=False,
            addresses=["10.20.0.15/24"],
            gateway4="10.20.0.1",
            nameservers=["1.1.1.1"],
        ),
    )
    rendered = network_config(ci)
    assert rendered is not None
    parsed = json.loads(rendered)
    assert parsed["ethernets"]["primary"]["addresses"] == ["10.20.0.15/24"]

    domain = build_domain(
        Layout(
            name="guest1",
            uuid=GUEST,
            vcpus=1,
            memory_mib=512,
            hardware=HardwareProfile(),
            paths=Paths(root="/pool/root.qcow2", data=[]),
            network="default",
            mac="52:54:00:aa:bb:cc",
            kvm=True,
            extra_interfaces=[
                ExtraInterface(
                    network="tenant-net-20",
                    mac="52:54:00:aa:bb:dd",
                    vlan_id=20,
                    security_group="web-ingress",
                )
            ],
        )
    )
    extra_iface = domain.devices.interfaces[1]  # type: ignore[union-attr]
    assert extra_iface.vlan is not None and extra_iface.vlan.tags[0].id == 20
    assert extra_iface.filterref is not None and extra_iface.filterref.filter == "web-ingress"


async def test_agent_host_bonds_and_floating_ip_sync() -> None:
    async with _networking_app() as (http, client):
        bond_spec = HostBondCreateSpec(
            name="bond0",
            mode="802.3ad",
            members=["eth0", "eth1"],
            mtu=9000,
            miimon_ms=100,
            ipv4_cidr="10.90.0.10/24",
        )
        created = await http.post(BONDS_PATH, json=bond_spec.model_dump(mode="json"))
        assert created.status_code == 200, created.text
        assert created.json() == {"name": "bond0", "mode": "802.3ad", "members": ["eth0", "eth1"], "active": True}

        ifaces = await client.list_host_interfaces()
        assert any(
            iface.name == "bond0" and iface.bond is not None and iface.bond.mode == "802.3ad" for iface in ifaces
        )

        fip_id = uuid4()
        sync_bind = FloatingIpSyncSpec(
            allocation_id=fip_id,
            floating_ip="203.0.113.50",
            action="bind",
            target_ip="10.20.0.15",
            mac="52:54:00:aa:bb:cc",
        )
        bound = await http.post(FLOATING_IPS_PATH, json=sync_bind.model_dump(mode="json"))
        assert bound.status_code == 200
        filter_name = bound.json()["filter_name"]
        assert any(f.name == filter_name for f in await client.list_nwfilters())

        sync_unbind = FloatingIpSyncSpec(allocation_id=fip_id, floating_ip="203.0.113.50", action="unbind")
        assert (await http.post(FLOATING_IPS_PATH, json=sync_unbind.model_dump(mode="json"))).status_code == 200
        assert not any(f.name == filter_name for f in await client.list_nwfilters())

        assert (await http.delete(f"{BONDS_PATH}/bond0")).status_code == 204
