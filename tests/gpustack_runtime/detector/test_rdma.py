from __future__ import annotations as __future_annotations__

import errno
import os
import socket
import struct
from typing import TYPE_CHECKING

import pytest

from gpustack_runtime.deployer.__hostfs__ import open_host_root
from gpustack_runtime.detector import rdma
from gpustack_runtime.detector.__types__ import TopologyDistanceEnum
from gpustack_runtime.detector.rdma import (
    _ETHTOOL_MSG_FEC_GET,
    _ETHTOOL_MSG_STATS_GET,
    RDMAPortCounters,
    RDMAPortInfo,
    _build_ethtool_fec_request,
    _build_ethtool_stats_request,
    _netlink_exchange,
    _parse_ethtool_fec_reply,
    _parse_ethtool_stats_reply,
    collect_rdma_port_counters,
    detect_rdma_ports,
    get_gpu_rdma_affinities,
)

if TYPE_CHECKING:
    from pathlib import Path

UINT64_MAX = (1 << 64) - 1
NDR_RATE_GBPS = 400.0
ROCE_200_RATE_GBPS = 200.0


def _make_host_root(tmp_path: Path) -> Path:
    root = tmp_path / "host"
    for marker in ("etc", "proc", "usr", "sys"):
        (root / marker).mkdir(parents=True, exist_ok=True)
    return root


def _pack_nla(attr_type: int, payload: bytes, *, nested: bool = False) -> bytes:
    raw_type = attr_type | (0x8000 if nested else 0)
    nla_len = 4 + len(payload)
    padded_len = (nla_len + 3) & ~3
    return (
        struct.pack("=HH", nla_len, raw_type)
        + payload
        + b"\x00" * (padded_len - nla_len)
    )


def _create_pci_device(
    sysfs: Path,
    topo_rel: str,
    bdf: str,
    *,
    pci_class: str = "0x020700",
    vendor: str = "0x15b3",
    numa_node: int | None = 0,
    is_vf: bool = False,
) -> Path:
    real_dev = sysfs / "devices" / topo_rel / bdf
    real_dev.mkdir(parents=True, exist_ok=True)
    (real_dev / "class").write_text(f"{pci_class}\n", encoding="utf-8")
    (real_dev / "vendor").write_text(f"{vendor}\n", encoding="utf-8")
    (real_dev / "config").write_bytes(b"\xb3\x15\x1b\x10" + b"\x00" * 60)
    if numa_node is not None:
        (real_dev / "numa_node").write_text(f"{numa_node}\n", encoding="utf-8")
    if is_vf:
        (real_dev / "physfn").symlink_to("../0000:07:00.0")

    bus_dir = sysfs / "bus" / "pci" / "devices"
    bus_dir.mkdir(parents=True, exist_ok=True)
    bus_link = bus_dir / bdf
    if bus_link.exists() or bus_link.is_symlink():
        bus_link.unlink()
    bus_link.symlink_to(os.path.relpath(real_dev, bus_dir))
    return real_dev


def _create_ib_adapter(
    sysfs: Path,
    adapter: str,
    *,
    pci_dev: Path | None,
    ports: dict[int, dict],
    device_netdevs: dict[str, dict] | None = None,
) -> Path:
    ib_class = sysfs / "class" / "infiniband"
    ib_class.mkdir(parents=True, exist_ok=True)

    if pci_dev is not None:
        adapter_real = pci_dev / "infiniband" / adapter
        adapter_real.mkdir(parents=True, exist_ok=True)
        (adapter_real / "device").symlink_to(
            os.path.relpath(pci_dev, adapter_real),
        )
        (ib_class / adapter).symlink_to(os.path.relpath(adapter_real, ib_class))
    else:
        adapter_real = ib_class / adapter
        adapter_real.mkdir(parents=True, exist_ok=True)

    if device_netdevs and pci_dev is not None:
        dev_net_dir = pci_dev / "net"
        dev_net_dir.mkdir(parents=True, exist_ok=True)
        class_net_dir = sysfs / "class" / "net"
        class_net_dir.mkdir(parents=True, exist_ok=True)
        for ndev, meta in device_netdevs.items():
            ndev_dir = dev_net_dir / ndev
            ndev_dir.mkdir(parents=True, exist_ok=True)
            if "dev_port" in meta:
                (ndev_dir / "dev_port").write_text(
                    f"{meta['dev_port']}\n",
                    encoding="utf-8",
                )
            if "ifindex" in meta:
                (ndev_dir / "ifindex").write_text(
                    f"{meta['ifindex']}\n",
                    encoding="utf-8",
                )
            if "carrier_down_count" in meta:
                (ndev_dir / "carrier_down_count").write_text(
                    f"{meta['carrier_down_count']}\n",
                    encoding="utf-8",
                )
            if "statistics" in meta:
                stats_dir = ndev_dir / "statistics"
                stats_dir.mkdir(parents=True, exist_ok=True)
                for k, v in meta["statistics"].items():
                    (stats_dir / k).write_text(f"{v}\n", encoding="utf-8")
            (class_net_dir / ndev).symlink_to(
                os.path.relpath(ndev_dir, class_net_dir),
            )

    for port_num, pdata in ports.items():
        pdir = adapter_real / "ports" / str(port_num)
        pdir.mkdir(parents=True, exist_ok=True)
        for key in ("state", "phys_state", "link_layer", "rate"):
            if key in pdata:
                (pdir / key).write_text(f"{pdata[key]}\n", encoding="utf-8")
        if "gid_ndevs" in pdata:
            ndevs_dir = pdir / "gid_attrs" / "ndevs"
            ndevs_dir.mkdir(parents=True, exist_ok=True)
            for idx, ndev_name in enumerate(pdata["gid_ndevs"]):
                (ndevs_dir / str(idx)).write_text(f"{ndev_name}\n", encoding="utf-8")
        for sub in ("counters", "hw_counters", "counters_ext"):
            if sub in pdata:
                sub_dir = pdir / sub
                sub_dir.mkdir(parents=True, exist_ok=True)
                for cname, cval in pdata[sub].items():
                    (sub_dir / cname).write_text(f"{cval}\n", encoding="utf-8")

    return adapter_real


# --------------------------------------------------------------------------- #
# 1. ReadOnlyHostFS.listdir() and ReadOnlyHostFS.readlink() tests              #
# --------------------------------------------------------------------------- #
def test_hostfs_listdir_and_readlink_confined(tmp_path):
    outside = tmp_path / "outside_secret"
    outside.mkdir()
    (outside / "secret.txt").write_text("secret", encoding="utf-8")

    root = _make_host_root(tmp_path)
    (root / "usr" / "lib").mkdir(parents=True)
    (root / "usr" / "lib" / "b.so").write_text("b", encoding="utf-8")
    (root / "usr" / "lib" / "a.so").write_text("a", encoding="utf-8")
    (root / "lib").symlink_to("/usr/lib")
    (root / "usr" / "rel_link").symlink_to("lib/a.so")
    (root / "proc" / "1" / "ns").mkdir(parents=True)
    (root / "proc" / "1" / "ns" / "net").symlink_to("net:[4026531992]")

    # Escaping symlinks (both relative from root and absolute with ..)
    (root / "escape_dir").symlink_to("../outside_secret")
    (root / "usr" / "deep_escape").symlink_to("../../outside_secret")
    (root / "usr" / "abs_escape").symlink_to("/../outside_secret")

    # Symlink loop
    (root / "loop_a").symlink_to("loop_b")
    (root / "loop_b").symlink_to("loop_a")

    with open_host_root(str(root)) as hfs:
        # listdir on real dir, symlinked dir, and root
        assert hfs.listdir("/usr/lib") == ["a.so", "b.so"]
        assert hfs.listdir("/lib") == ["a.so", "b.so"]
        assert set(hfs.listdir("/")) >= {"etc", "proc", "usr", "sys", "lib"}

        # listdir missing and non-directory paths
        with pytest.raises(FileNotFoundError):
            hfs.listdir("/does/not/exist")
        with pytest.raises(NotADirectoryError):
            hfs.listdir("/usr/lib/a.so")

        # listdir rejects escaping symlinks and loops
        with pytest.raises(PermissionError, match="escapes host root"):
            hfs.listdir("/escape_dir")
        with pytest.raises(OSError, match="symlink hops") as exc_info:
            hfs.listdir("/loop_a")
        assert exc_info.value.errno == errno.ELOOP

        # readlink on valid symlinks (including virtual proc ns symlink)
        assert hfs.readlink("/lib") == "/usr/lib"
        assert hfs.readlink("/usr/rel_link") == "lib/a.so"
        assert hfs.readlink("/proc/1/ns/net") == "net:[4026531992]"

        # readlink returns None for missing paths, regular files, directories, and root
        assert hfs.readlink("/does/not/exist") is None
        assert hfs.readlink("/usr/lib/a.so") is None
        assert hfs.readlink("/usr/lib") is None
        assert hfs.readlink("/") is None

        # readlink blocks symlink targets escaping the host root
        with pytest.raises(PermissionError, match="escapes host root"):
            hfs.readlink("/escape_dir")
        with pytest.raises(PermissionError, match="escapes host root"):
            hfs.readlink("/usr/deep_escape")
        with pytest.raises(PermissionError, match="escapes host root"):
            hfs.readlink("/usr/abs_escape")


# --------------------------------------------------------------------------- #
# 2. Physical RDMA port inventory & exclusion rules                            #
# --------------------------------------------------------------------------- #
def test_detect_rdma_ports_discovers_pf_and_excludes_vf_and_software(tmp_path):
    sysfs = tmp_path / "sys"

    # PF InfiniBand adapter with ACTIVE port 1 and DOWN port 2
    ib_pci = _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:07:00.0",
        pci_class="0x020700",
        numa_node=0,
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_0",
        pci_dev=ib_pci,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
                "rate": "400 Gb/sec (4X NDR)",
                "hw_counters": {
                    "link_downed": 2,
                    "port_rcv_data": 1000,
                    "port_xmit_data": 2000,
                },
            },
            2: {
                "state": "1: DOWN",
                "phys_state": "2: Polling",
                "link_layer": "InfiniBand",
                "rate": "100 Gb/sec (4X EDR)",
                "counters": {"link_downed": 5},
            },
        },
        device_netdevs={"ibp7s0": {"dev_port": 0}},
    )

    # PF RoCE (Ethernet) adapter with INIT port 1, numa_node=-1 -> None
    roce_pci = _create_pci_device(
        sysfs,
        "pci0000:80/0000:80:01.0",
        "0000:81:00.0",
        pci_class="0x020000",
        numa_node=-1,
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_1",
        pci_dev=roce_pci,
        ports={
            1: {
                "state": "2: INIT",
                "phys_state": "5: LinkUp",
                "link_layer": "Ethernet",
                "rate": "200 Gb/sec (2X 100GbE)",
                "gid_ndevs": ["", "ens3f0np0"],
                "hw_counters": {
                    "np_cnp_sent": 12,
                    "rp_cnp_handled": 8,
                    "out_of_buffer": 0,
                },
            },
        },
        device_netdevs={
            "ens3f0np0": {
                "dev_port": 0,
                "carrier_down_count": 3,
                "statistics": {"rx_bytes": 987654, "tx_bytes": 123456},
            },
        },
    )

    # SR-IOV VF adapter -> MUST be excluded (device/physfn exists)
    vf_pci = _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:07:00.2",
        pci_class="0x020700",
        numa_node=0,
        is_vf=True,
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_vf0",
        pci_dev=vf_pci,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
                "rate": "400 Gb/sec (4X NDR)",
            },
        },
    )

    # Software RDMA adapters (rxe0, siw0) without PCI device symlink -> MUST be excluded
    _create_ib_adapter(
        sysfs,
        "rxe0",
        pci_dev=None,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "Ethernet",
                "rate": "100 Gb/sec",
            },
        },
    )
    _create_ib_adapter(
        sysfs,
        "siw0",
        pci_dev=None,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "Ethernet",
                "rate": "100 Gb/sec",
            },
        },
    )

    ports = detect_rdma_ports(sysfs_root=str(sysfs))
    assert len(ports) == 3

    p0, p1, p2 = ports
    assert isinstance(p0, RDMAPortInfo)
    assert (p0.adapter, p0.port) == ("mlx5_0", 1)
    assert p0.link_layer == "InfiniBand"
    assert p0.state == "ACTIVE"
    assert p0.state_code == 4
    assert p0.phys_state == "LinkUp"
    assert p0.rate_gbps == NDR_RATE_GBPS
    assert p0.netdev == "ibp7s0"
    assert p0.pci_bdf == "0000:07:00.0"
    assert p0.numa_node == 0
    assert p0.supported_counters == ["link_down", "rx_bytes", "tx_bytes"]
    assert p0.to_dict()["adapter"] == "mlx5_0"

    assert (p1.adapter, p1.port) == ("mlx5_0", 2)
    assert p1.state == "DOWN"
    assert p1.state_code == 1
    assert p1.phys_state == "Polling"
    assert p1.netdev is None
    assert p1.supported_counters == ["link_down"]

    assert (p2.adapter, p2.port) == ("mlx5_1", 1)
    assert p2.link_layer == "Ethernet"
    assert p2.state == "INIT"
    assert p2.state_code == 2
    assert p2.rate_gbps == ROCE_200_RATE_GBPS
    assert p2.netdev == "ens3f0np0"
    assert p2.pci_bdf == "0000:81:00.0"
    assert p2.numa_node is None
    assert p2.supported_counters == [
        "link_down",
        "np_cnp_sent",
        "out_of_buffer",
        "rp_cnp_handled",
        "rx_bytes",
        "tx_bytes",
    ]


# --------------------------------------------------------------------------- #
# 3. Counter priority, unit conversions, UINT64_MAX & None semantics           #
# --------------------------------------------------------------------------- #
def test_collect_rdma_counters_priority_units_and_none_semantics(tmp_path):
    sysfs = tmp_path / "sys"

    # Port 1: 64-bit hw_counters take precedence over narrow saturating counters/
    pci_ib = _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:07:00.0",
        pci_class="0x020700",
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_0",
        pci_dev=pci_ib,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
                "rate": "400 Gb/sec (4X NDR)",
                "counters": {
                    "link_downed": 255,  # saturated 8-bit
                    "symbol_error": 65535,  # saturated 16-bit
                    "port_rcv_errors": 10,
                    "port_xmit_discards": 11,
                    "excessive_buffer_overrun_errors": 12,
                    "port_rcv_data": 50,
                    "port_xmit_data": 60,
                },
                "hw_counters": {
                    "link_downed": 1024,
                    "phy_symbol_errors": 90000,
                    "port_rcv_errors": 100,
                    "port_xmit_discards": 200,
                    "excessive_buffer_overrun_errors": 300,
                    "port_rcv_data": 250,  # 4-byte words -> 1000 bytes
                    "port_xmit_data": 500,  # 4-byte words -> 2000 bytes
                    "rx_corrected_bits": 7777,
                    "fec_corrected_blocks": 88,
                    "fec_uncorrectable_blocks": UINT64_MAX,  # kernel unsupported -> None!
                },
            },
            # Port 2: counters_ext 64-bit x4 fallback + narrow counters/ fallback
            2: {
                "state": "3: ARMED",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
                "rate": "200 Gb/sec (4X HDR)",
                "counters": {
                    "link_downed": 7,
                    "symbol_error": 42,
                    "port_rcv_data": 10,
                    "port_xmit_data": 20,
                },
                "counters_ext": {
                    "port_rcv_data_64": 1000,  # x4 -> 4000 bytes
                    "port_xmit_data_64": 2000,  # x4 -> 8000 bytes
                },
            },
        },
    )

    # RoCE port: netdev carrier_down_count preferred over narrow counters/link_downed,
    # netdev statistics rx_bytes/tx_bytes NOT multiplied by 4!
    pci_roce = _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:08:00.0",
        pci_class="0x020000",
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_1",
        pci_dev=pci_roce,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "Ethernet",
                "rate": "100 Gb/sec",
                "gid_ndevs": ["eth1"],
                "counters": {
                    "link_downed": 255,
                },
                "hw_counters": {
                    "np_cnp_sent": 0,  # legitimate zero IS reported
                    "rp_cnp_handled": UINT64_MAX,  # unsupported -> None
                },
            },
        },
        device_netdevs={
            "eth1": {
                "dev_port": 0,
                "carrier_down_count": 312,
                "statistics": {"rx_bytes": 4096, "tx_bytes": 8192},
            },
        },
    )

    counters = collect_rdma_port_counters(sysfs_root=str(sysfs))
    assert len(counters) == 3

    c0, c1, c2 = counters
    assert isinstance(c0, RDMAPortCounters)
    assert c0.link_down == 1024
    assert c0.pcs_symbol_errors == 90000
    assert c0.port_rcv_errors == 100
    assert c0.port_xmit_discards == 200
    assert c0.excessive_buffer_overrun_errors == 300
    assert c0.rx_bytes == 1000  # 250 * 4
    assert c0.tx_bytes == 2000  # 500 * 4
    # Distinct FEC counters: bits vs blocks never merged, UINT64_MAX -> None
    assert c0.fec_corrected_bits == 7777
    assert c0.fec_corrected_blocks == 88
    assert c0.fec_uncorrectable_blocks is None
    assert "fec_uncorrectable_blocks" not in c0.supported_counters
    assert "np_cnp_sent" not in c0.supported_counters
    assert c0.np_cnp_sent is None
    assert c0.to_dict()["rx_bytes"] == 1000

    assert c1.state == "ARMED"
    assert c1.state_code == 3
    assert c1.link_down == 7
    assert c1.pcs_symbol_errors == 42
    assert c1.rx_bytes == 4000  # 1000 * 4 from counters_ext
    assert c1.tx_bytes == 8000  # 2000 * 4 from counters_ext
    assert c1.supported_counters == [
        "link_down",
        "pcs_symbol_errors",
        "rx_bytes",
        "tx_bytes",
    ]

    assert c2.link_down == 312  # netdev carrier_down_count beat counters/link_downed
    assert c2.rx_bytes == 4096  # raw netdev bytes (NOT multiplied by 4)
    assert c2.tx_bytes == 8192
    assert c2.np_cnp_sent == 0  # legitimate 0 preserved
    assert c2.rp_cnp_handled is None  # UINT64_MAX mapped to None
    assert c2.out_of_buffer is None
    assert c2.supported_counters == [
        "link_down",
        "np_cnp_sent",
        "rx_bytes",
        "tx_bytes",
    ]


# --------------------------------------------------------------------------- #
# 4. Generic Netlink ethtool wire-format TLV decoding & netns/ifindex checks   #
# --------------------------------------------------------------------------- #
def test_parse_ethtool_fec_reply_wire_format():
    # ETHTOOL_A_FEC_STATS (5) -> nested:
    #   ETHTOOL_A_FEC_STAT_PAD (1) = empty
    #   ETHTOOL_A_FEC_STAT_CORRECTED (2) = [total=1234, lane0=600, lane1=634]
    #   ETHTOOL_A_FEC_STAT_UNCORR (3) = [total=UINT64_MAX] -> None!
    #   ETHTOOL_A_FEC_STAT_CORR_BITS (4) = [total=9876543210]
    fec_stat_attrs = (
        _pack_nla(1, b"")
        + _pack_nla(2, struct.pack("=QQQ", 1234, 600, 634))
        + _pack_nla(3, struct.pack("=Q", UINT64_MAX))
        + _pack_nla(4, struct.pack("=Q", 9876543210))
    )
    payload = _pack_nla(5, fec_stat_attrs, nested=True)

    parsed = _parse_ethtool_fec_reply(payload)
    assert parsed == {
        "fec_corrected_blocks": 1234,
        "fec_uncorrectable_blocks": None,
        "fec_corrected_bits": 9876543210,
    }


def test_parse_ethtool_stats_reply_wire_format():
    # ETHTOOL_A_STATS_GRP (4) -> nested:
    #   ETHTOOL_A_STATS_GRP_ID (2) = ETHTOOL_STATS_ETH_PHY (0)
    #   ETHTOOL_A_STATS_GRP_STAT (4) -> nested:
    #     ETHTOOL_A_STATS_GRP_PAD (1) = empty (0-byte pad ignored)
    #     ETHTOOL_A_STATS_ETH_PHY_5_SYM_ERR (0) = 54321
    stat_nest = _pack_nla(1, b"") + _pack_nla(0, struct.pack("=Q", 54321))
    grp_attrs = _pack_nla(2, struct.pack("=I", 0)) + _pack_nla(
        4,
        stat_nest,
        nested=True,
    )
    # Also include an unrelated ETH_MAC group (ID=1) that must be ignored.
    mac_stat_nest = _pack_nla(0, struct.pack("=Q", 999999))
    mac_grp = _pack_nla(2, struct.pack("=I", 1)) + _pack_nla(
        4,
        mac_stat_nest,
        nested=True,
    )
    payload = _pack_nla(4, mac_grp, nested=True) + _pack_nla(4, grp_attrs, nested=True)

    parsed = _parse_ethtool_stats_reply(payload)
    assert parsed == {"pcs_symbol_errors": 54321}

    # UINT64_MAX symbol error maps to None
    stat_nest_unavail = _pack_nla(0, struct.pack("=Q", UINT64_MAX))
    grp_unavail = _pack_nla(2, struct.pack("=I", 0)) + _pack_nla(
        4,
        stat_nest_unavail,
        nested=True,
    )
    parsed_unavail = _parse_ethtool_stats_reply(
        _pack_nla(4, grp_unavail, nested=True),
    )
    assert parsed_unavail == {"pcs_symbol_errors": None}


def test_ethtool_netlink_request_builders_wire_format():
    fec_req = _build_ethtool_fec_request(family_id=27, seq=7, ifindex=4)
    nl_len, nl_type, nl_flags, nl_seq, nl_pid = struct.unpack_from("=IHHII", fec_req, 0)
    cmd, version, reserved = struct.unpack_from("=BBH", fec_req, 16)
    assert nl_len == len(fec_req)
    assert nl_type == 27
    assert nl_flags & 0x01  # NLM_F_REQUEST
    assert nl_seq == 7
    assert nl_pid == 0
    assert cmd == _ETHTOOL_MSG_FEC_GET
    assert version == 1
    assert reserved == 0

    stats_req = _build_ethtool_stats_request(family_id=27, seq=8, ifindex=4)
    nl_len2, nl_type2, _, nl_seq2, _ = struct.unpack_from("=IHHII", stats_req, 0)
    cmd2, version2, _ = struct.unpack_from("=BBH", stats_req, 16)
    assert nl_len2 == len(stats_req)
    assert nl_type2 == 27
    assert nl_seq2 == 8
    assert cmd2 == _ETHTOOL_MSG_STATS_GET
    assert version2 == 1


def test_netlink_exchange_handles_multi_and_error():
    class FakeNetlinkSocket:
        def __init__(self, frames: list[bytes]) -> None:
            self._frames = list(frames)
            self.sent: list[bytes] = []

        def send(self, data: bytes) -> int:
            self.sent.append(data)
            return len(data)

        def recv(self, _bufsize: int) -> bytes:
            return self._frames.pop(0) if self._frames else b""

    def make_nlmsg(nl_type: int, flags: int, seq: int, body: bytes) -> bytes:
        nl_len = 16 + len(body)
        padded = (nl_len + 3) & ~3
        return (
            struct.pack("=IHHII", nl_len, nl_type, flags, seq, 0)
            + body
            + b"\x00" * (padded - nl_len)
        )

    # Multi-part reply followed by NLMSG_DONE
    genl_body = struct.pack("=BBH", _ETHTOOL_MSG_STATS_GET, 1, 0) + _pack_nla(
        4,
        _pack_nla(2, struct.pack("=I", 0))
        + _pack_nla(4, _pack_nla(0, struct.pack("=Q", 77)), nested=True),
        nested=True,
    )
    frame_part = make_nlmsg(27, 0x02, 5, genl_body)
    frame_done = make_nlmsg(3, 0x02, 5, struct.pack("=i", 0))
    sock_ok = FakeNetlinkSocket([frame_part, frame_done])
    payloads = _netlink_exchange(sock_ok, b"req", expected_seq=5)
    assert len(payloads) == 1
    assert _parse_ethtool_stats_reply(payloads[0]) == {"pcs_symbol_errors": 77}

    # NLMSG_ERROR with -EOPNOTSUPP returns empty list cleanly
    err_frame = make_nlmsg(2, 0, 6, struct.pack("=i", -errno.EOPNOTSUPP))
    sock_err = FakeNetlinkSocket([err_frame])
    assert _netlink_exchange(sock_err, b"req", expected_seq=6) == []


def test_host_root_netns_and_ifindex_verification(tmp_path, monkeypatch):
    root = _make_host_root(tmp_path)
    sysfs = root / "sys"
    (root / "proc" / "1" / "ns").mkdir(parents=True)
    (root / "proc" / "1" / "ns" / "net").symlink_to("net:[4026531992]")

    pci_roce = _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:07:00.0",
        pci_class="0x020000",
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_0",
        pci_dev=pci_roce,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "Ethernet",
                "rate": "400 Gb/sec",
                "gid_ndevs": ["eth0"],
                "counters": {"symbol_error": 12},
            },
        },
        device_netdevs={"eth0": {"dev_port": 0, "ifindex": 5}},
    )

    queried_ifindexes: list[int] = []

    def fake_query(_netdev: str, ifindex: int) -> dict[str, int | None]:
        queried_ifindexes.append(ifindex)
        return {
            "pcs_symbol_errors": 99999,
            "fec_corrected_bits": 500000,
            "fec_corrected_blocks": 42,
            "fec_uncorrectable_blocks": 1,
        }

    monkeypatch.setattr(rdma, "_query_ethtool_counters", fake_query)

    # Case A: different netns -> skip Generic Netlink completely!
    monkeypatch.setattr(rdma, "_read_self_netns", lambda: "net:[4026539999]")
    monkeypatch.setattr(socket, "if_nametoindex", lambda _name: 5)
    c_diff_ns = collect_rdma_port_counters(host_root=str(root))
    assert len(c_diff_ns) == 1
    assert queried_ifindexes == []
    assert (
        c_diff_ns[0].pcs_symbol_errors == 12
    )  # fell back to sysfs counters/symbol_error
    assert c_diff_ns[0].fec_corrected_bits is None
    assert "fec_corrected_bits" not in c_diff_ns[0].supported_counters

    # Case B: matching netns, mismatched ifindex -> skip Generic Netlink!
    monkeypatch.setattr(rdma, "_read_self_netns", lambda: "net:[4026531992]")
    monkeypatch.setattr(socket, "if_nametoindex", lambda _name: 99)
    c_diff_idx = collect_rdma_port_counters(host_root=str(root))
    assert queried_ifindexes == []
    assert c_diff_idx[0].fec_corrected_blocks is None

    # Case C: matching netns AND matching ifindex -> Generic Netlink runs and takes priority!
    monkeypatch.setattr(socket, "if_nametoindex", lambda _name: 5)
    c_match = collect_rdma_port_counters(host_root=str(root))
    assert queried_ifindexes == [5]
    assert c_match[0].pcs_symbol_errors == 99999
    assert c_match[0].fec_corrected_bits == 500000
    assert c_match[0].fec_corrected_blocks == 42
    assert c_match[0].fec_uncorrectable_blocks == 1
    assert c_match[0].supported_counters == [
        "fec_corrected_bits",
        "fec_corrected_blocks",
        "fec_uncorrectable_blocks",
        "pcs_symbol_errors",
    ]


# --------------------------------------------------------------------------- #
# 5. GPU-to-RDMA affinity matrix & non-Linux default behavior                  #
# --------------------------------------------------------------------------- #
def test_get_gpu_rdma_affinities(tmp_path):
    sysfs = tmp_path / "sys"
    _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0",
        "0000:02:00.0",
        pci_class="0x030200",
        vendor="0x10de",
        numa_node=0,
    )
    nic0_pci = _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0",
        "0000:02:00.1",
        pci_class="0x020700",
        numa_node=0,
    )
    nic1_pci = _create_pci_device(
        sysfs,
        "pci0000:80/0000:80:01.0",
        "0000:81:00.0",
        pci_class="0x020700",
        numa_node=1,
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_0",
        pci_dev=nic0_pci,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
            },
        },
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_1",
        pci_dev=nic1_pci,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
            },
        },
    )

    rdma_ports = detect_rdma_ports(sysfs_root=str(sysfs))
    affinities = get_gpu_rdma_affinities(
        ["0000:02:00.0"],
        rdma_ports,
        sysfs_root=str(sysfs),
    )
    assert affinities == [
        [int(TopologyDistanceEnum.PIX), int(TopologyDistanceEnum.SYS)],
    ]


def test_get_gpu_rdma_affinities_via_host_root(tmp_path):
    root = _make_host_root(tmp_path)
    sysfs = root / "sys"
    _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0",
        "0000:02:00.0",
        pci_class="0x030200",
        vendor="0x10de",
        numa_node=0,
    )
    nic0_pci = _create_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0",
        "0000:02:00.1",
        pci_class="0x020700",
        numa_node=0,
    )
    nic1_pci = _create_pci_device(
        sysfs,
        "pci0000:80/0000:80:01.0",
        "0000:81:00.0",
        pci_class="0x020700",
        numa_node=1,
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_0",
        pci_dev=nic0_pci,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
            },
        },
    )
    _create_ib_adapter(
        sysfs,
        "mlx5_1",
        pci_dev=nic1_pci,
        ports={
            1: {
                "state": "4: ACTIVE",
                "phys_state": "5: LinkUp",
                "link_layer": "InfiniBand",
            },
        },
    )

    rdma_ports = detect_rdma_ports(host_root=str(root))
    affinities = get_gpu_rdma_affinities(
        ["0000:02:00.0"],
        rdma_ports,
        host_root=str(root),
    )
    assert affinities == [
        [int(TopologyDistanceEnum.PIX), int(TopologyDistanceEnum.SYS)],
    ]
    # Missing host root degrades cleanly to UNK.
    assert get_gpu_rdma_affinities(
        ["0000:02:00.0"],
        rdma_ports,
        host_root=str(tmp_path / "missing_host"),
    ) == [[int(TopologyDistanceEnum.UNK), int(TopologyDistanceEnum.UNK)]]


def test_non_linux_default_paths_return_empty(monkeypatch, tmp_path):
    monkeypatch.setattr(rdma.sys, "platform", "darwin")
    assert detect_rdma_ports() == []
    assert collect_rdma_port_counters() == []
    # Invalid/missing host root degrades cleanly without raising.
    assert detect_rdma_ports(host_root=str(tmp_path / "missing_host")) == []
    assert collect_rdma_port_counters(host_root=str(tmp_path / "missing_host")) == []
