from __future__ import annotations as __future_annotations__

import logging
import posixpath
import re
import socket
import struct
import sys
from contextlib import AbstractContextManager, suppress
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

from .__utils__ import compute_gpu_nic_distances, normalize_pci_bdf

if TYPE_CHECKING:
    from ..deployer.__hostfs__ import ReadOnlyHostFS

logger = logging.getLogger(__name__)

_UINT64_MAX = (1 << 64) - 1
_MAX_SYSFS_READ_BYTES = 65536
_NETLINK_TIMEOUT_SECONDS = 1.0
_NETLINK_RECV_BUF = 65536

# Netlink / Generic Netlink wire constants (linux/netlink.h, linux/genetlink.h).
_NETLINK_GENERIC = 16
_NLMSG_ERROR = 2
_NLMSG_DONE = 3
_NLM_F_REQUEST = 0x01
_NLM_F_MULTI = 0x02
_NLA_F_NESTED = 0x8000
_NLA_TYPE_MASK = 0x3FFF
_GENL_ID_CTRL = 0x10
_CTRL_CMD_GETFAMILY = 3
_CTRL_ATTR_FAMILY_ID = 1
_CTRL_ATTR_FAMILY_NAME = 2

# Ethtool Generic Netlink UAPI constants (include/uapi/linux/ethtool_netlink.h).
_ETHTOOL_GENL_NAME = b"ethtool\x00"
_ETHTOOL_GENL_VERSION = 1
_ETHTOOL_MSG_FEC_GET = 29
_ETHTOOL_MSG_STATS_GET = 32

_ETHTOOL_A_HEADER_DEV_INDEX = 1
_ETHTOOL_A_HEADER_FLAGS = 3
_ETHTOOL_FLAG_STATS = 1 << 2

_ETHTOOL_A_BITSET_NOMASK = 1
_ETHTOOL_A_BITSET_SIZE = 2
_ETHTOOL_A_BITSET_VALUE = 4

_ETHTOOL_A_FEC_HEADER = 1
_ETHTOOL_A_FEC_STATS = 5
_ETHTOOL_A_FEC_STAT_CORRECTED = 2
_ETHTOOL_A_FEC_STAT_UNCORR = 3
_ETHTOOL_A_FEC_STAT_CORR_BITS = 4

_ETHTOOL_A_STATS_HEADER = 2
_ETHTOOL_A_STATS_GROUPS = 3
_ETHTOOL_A_STATS_GRP = 4
_ETHTOOL_A_STATS_GRP_ID = 2
_ETHTOOL_A_STATS_GRP_STAT = 4

_ETHTOOL_STATS_ETH_PHY = 0
_ETHTOOL_A_STATS_ETH_PHY_5_SYM_ERR = 0

_IB_PORT_STATE_BY_CODE: dict[int, str] = {
    0: "UNKNOWN",
    1: "DOWN",
    2: "INIT",
    3: "ARMED",
    4: "ACTIVE",
    5: "ACTIVE_DEFER",
}

_IB_PORT_CODE_BY_NAME: dict[str, int] = {
    "UNKNOWN": 0,
    "NOP": 0,
    "DOWN": 1,
    "INIT": 2,
    "ARMED": 3,
    "ACTIVE": 4,
    "ACTIVE_DEFER": 5,
}

_RATE_RE = re.compile(
    r"^\s*(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>[GMTE]?b/sec|Gbps|Mbps)?",
    re.IGNORECASE,
)

CANONICAL_RDMA_COUNTERS: tuple[str, ...] = (
    "excessive_buffer_overrun_errors",
    "fec_corrected_bits",
    "fec_corrected_blocks",
    "fec_uncorrectable_blocks",
    "link_down",
    "np_cnp_sent",
    "out_of_buffer",
    "pcs_symbol_errors",
    "port_rcv_errors",
    "port_xmit_discards",
    "rp_cnp_handled",
    "rx_bytes",
    "tx_bytes",
)


@dataclass
class RDMAPortInfo:
    """
    Physical RDMA (InfiniBand or RoCE) port inventory information.
    """

    adapter: str
    port: int
    link_layer: str
    state: str
    state_code: int
    phys_state: str
    rate_gbps: float | None
    netdev: str | None
    pci_bdf: str | None
    numa_node: int | None
    supported_counters: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable dictionary representation."""
        return asdict(self)


@dataclass
class RDMAPortCounters:
    """
    Physical RDMA port link-health and throughput counters.

    Unsupported or unavailable counters are always ``None`` and omitted from
    ``supported_counters`` rather than substituted with ``0``.
    """

    adapter: str
    port: int
    link_layer: str
    state: str
    state_code: int
    rate_gbps: float | None
    netdev: str | None
    pci_bdf: str | None
    link_down: int | None = None
    pcs_symbol_errors: int | None = None
    fec_corrected_bits: int | None = None
    fec_corrected_blocks: int | None = None
    fec_uncorrectable_blocks: int | None = None
    port_rcv_errors: int | None = None
    port_xmit_discards: int | None = None
    excessive_buffer_overrun_errors: int | None = None
    np_cnp_sent: int | None = None
    rp_cnp_handled: int | None = None
    out_of_buffer: int | None = None
    rx_bytes: int | None = None
    tx_bytes: int | None = None
    supported_counters: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable dictionary representation."""
        return asdict(self)


class _SysFSReader(AbstractContextManager["_SysFSReader"]):
    """Read-only sysfs accessor backed either by local Path or ReadOnlyHostFS."""

    def __init__(
        self,
        *,
        host_root: str | None = None,
        sysfs_root: str = "/sys",
    ) -> None:
        self._host_root = host_root
        self._sysfs_root = sysfs_root.rstrip("/") or "/sys"
        self._hfs: ReadOnlyHostFS | None = None
        self._local_root = Path(self._sysfs_root)

    def __enter__(self) -> Self:
        if self._host_root is not None:
            # Break circular import between detector and deployer packages.
            from ..deployer.__hostfs__ import open_host_root  # noqa: PLC0415

            self._hfs = open_host_root(self._host_root)
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if self._hfs is not None:
            self._hfs.close()
            self._hfs = None

    @property
    def uses_host_root(self) -> bool:
        return self._hfs is not None

    def _host_path(self, rel_path: str) -> str:
        rel = rel_path.lstrip("/")
        if not rel:
            return self._sysfs_root
        return f"{self._sysfs_root}/{rel}"

    def listdir(self, rel_path: str) -> list[str]:
        if self._hfs is not None:
            try:
                return self._hfs.listdir(self._host_path(rel_path))
            except (OSError, ValueError):
                return []

        target = self._local_root / rel_path.lstrip("/")
        try:
            return sorted(entry.name for entry in target.iterdir())
        except OSError:
            return []

    def exists(self, rel_path: str) -> bool:
        if self._hfs is not None:
            try:
                self._hfs.lstat(self._host_path(rel_path))
            except (OSError, ValueError):
                return False
            return True

        target = self._local_root / rel_path.lstrip("/")
        return target.is_symlink() or target.exists()

    def readlink(self, rel_path: str) -> str | None:
        if self._hfs is not None:
            try:
                return self._hfs.readlink(self._host_path(rel_path))
            except (OSError, ValueError):
                return None

        target = self._local_root / rel_path.lstrip("/")
        try:
            return str(target.readlink())
        except OSError:
            return None

    def read_text(
        self,
        rel_path: str,
        max_bytes: int = _MAX_SYSFS_READ_BYTES,
    ) -> str | None:
        if self._hfs is not None:
            try:
                raw = self._hfs.read_regular_file(
                    self._host_path(rel_path),
                    max_bytes,
                )
            except (OSError, ValueError):
                return None
            return raw.decode("utf-8", errors="ignore").strip()

        target = self._local_root / rel_path.lstrip("/")
        try:
            with target.open("rb") as f:
                raw = f.read(max_bytes)
        except OSError:
            return None
        return raw.decode("utf-8", errors="ignore").strip()

    def read_counter(self, rel_path: str) -> int | None:
        return _parse_counter_value(self.read_text(rel_path))

    def read_host_init_netns(self) -> str | None:
        if self._hfs is not None:
            try:
                return self._hfs.readlink("/proc/1/ns/net")
            except (OSError, ValueError):
                return None
        try:
            return str(Path("/proc/1/ns/net").readlink())
        except OSError:
            return None


def _read_self_netns() -> str | None:
    try:
        return str(Path("/proc/self/ns/net").readlink())
    except OSError:
        return None


def _parse_counter_value(raw: str | None) -> int | None:
    """
    Parse a non-negative integer counter value, mapping empty, invalid,
    negative, or kernel ``UINT64_MAX`` values to ``None``.
    """
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        val = int(text, 16) if text.startswith(("0x", "0X")) else int(text, 10)
    except ValueError:
        return None
    if val < 0 or val == _UINT64_MAX:
        return None
    return val


def _parse_port_state(raw: str | None) -> tuple[str, int]:
    if not raw:
        return "UNKNOWN", 0

    text = raw.strip()
    if ":" in text:
        code_part, name_part = text.split(":", 1)
        name = name_part.strip().upper()
        try:
            code = int(code_part.strip())
        except ValueError:
            code = _IB_PORT_CODE_BY_NAME.get(name, 0)
        if name in _IB_PORT_CODE_BY_NAME:
            normalized_code = _IB_PORT_CODE_BY_NAME[name]
            normalized_name = _IB_PORT_STATE_BY_CODE[normalized_code]
            return normalized_name, normalized_code
        if code in _IB_PORT_STATE_BY_CODE:
            return _IB_PORT_STATE_BY_CODE[code], code
        return "UNKNOWN", 0

    upper = text.upper()
    if upper in _IB_PORT_CODE_BY_NAME:
        code = _IB_PORT_CODE_BY_NAME[upper]
        return _IB_PORT_STATE_BY_CODE[code], code

    try:
        code = int(text)
    except ValueError:
        return "UNKNOWN", 0
    return _IB_PORT_STATE_BY_CODE.get(code, "UNKNOWN"), (
        code if code in _IB_PORT_STATE_BY_CODE else 0
    )


def _parse_phys_state(raw: str | None) -> str:
    if not raw:
        return "Unknown"
    text = raw.strip()
    if ":" in text:
        _, name = text.split(":", 1)
        name = name.strip()
        return name if name else "Unknown"
    return text or "Unknown"


def _parse_link_layer(raw: str | None) -> str:
    if not raw:
        return "Unknown"
    text = raw.strip()
    lower = text.lower()
    if lower == "infiniband":
        return "InfiniBand"
    if lower == "ethernet":
        return "Ethernet"
    return text or "Unknown"


def _parse_rate_gbps(raw: str | None) -> float | None:
    if not raw:
        return None
    matched = _RATE_RE.match(raw)
    if not matched:
        return None
    try:
        val = float(matched.group("value"))
    except ValueError:
        return None
    if val < 0:
        return None

    unit = (matched.group("unit") or "").lower()
    if unit.startswith("mb"):
        return val / 1000.0
    if unit.startswith("tb"):
        return val * 1000.0
    return val


def _parse_numa_node(raw: str | None) -> int | None:
    if not raw:
        return None
    try:
        val = int(raw.strip())
    except ValueError:
        return None
    return val if val >= 0 else None


# --------------------------------------------------------------------------- #
# Pure-Python Linux Generic Netlink (ethtool) encoding & TLV decoding          #
# --------------------------------------------------------------------------- #
def _nl_align(length: int) -> int:
    return (length + 3) & ~3


def _pack_nla(attr_type: int, payload: bytes, *, nested: bool = False) -> bytes:
    raw_type = attr_type | (_NLA_F_NESTED if nested else 0)
    nla_len = 4 + len(payload)
    padded_len = _nl_align(nla_len)
    return (
        struct.pack("=HH", nla_len, raw_type)
        + payload
        + b"\x00" * (padded_len - nla_len)
    )


def _iter_nlas(buf: bytes) -> list[tuple[int, bytes]]:
    attrs: list[tuple[int, bytes]] = []
    offset = 0
    total = len(buf)
    while offset + 4 <= total:
        nla_len, raw_type = struct.unpack_from("=HH", buf, offset)
        if nla_len < 4 or offset + nla_len > total:
            break
        attr_type = raw_type & _NLA_TYPE_MASK
        attrs.append((attr_type, buf[offset + 4 : offset + nla_len]))
        step = _nl_align(nla_len)
        if step <= 0:
            break
        offset += step
    return attrs


def _build_genl_message(
    family_id: int,
    cmd: int,
    seq: int,
    attrs: bytes,
    *,
    version: int = 1,
    flags: int = _NLM_F_REQUEST,
) -> bytes:
    genl_hdr = struct.pack("=BBH", cmd, version, 0)
    body = genl_hdr + attrs
    nl_len = 16 + len(body)
    nl_hdr = struct.pack("=IHHII", nl_len, family_id, flags, seq, 0)
    return nl_hdr + body


def _build_getfamily_request(seq: int) -> bytes:
    attrs = _pack_nla(_CTRL_ATTR_FAMILY_NAME, _ETHTOOL_GENL_NAME)
    return _build_genl_message(_GENL_ID_CTRL, _CTRL_CMD_GETFAMILY, seq, attrs)


def _parse_getfamily_reply(payload: bytes) -> int | None:
    for attr_type, attr_val in _iter_nlas(payload):
        if attr_type == _CTRL_ATTR_FAMILY_ID and len(attr_val) >= 2:
            return struct.unpack_from("=H", attr_val, 0)[0]
    return None


def _build_ethtool_fec_request(family_id: int, seq: int, ifindex: int) -> bytes:
    """Build a wire-format ``ETHTOOL_MSG_FEC_GET`` Generic Netlink request."""
    header_attrs = _pack_nla(
        _ETHTOOL_A_HEADER_DEV_INDEX,
        struct.pack("=I", ifindex),
    ) + _pack_nla(
        _ETHTOOL_A_HEADER_FLAGS,
        struct.pack("=I", _ETHTOOL_FLAG_STATS),
    )
    attrs = _pack_nla(_ETHTOOL_A_FEC_HEADER, header_attrs, nested=True)
    return _build_genl_message(
        family_id,
        _ETHTOOL_MSG_FEC_GET,
        seq,
        attrs,
        version=_ETHTOOL_GENL_VERSION,
    )


def _build_ethtool_stats_request(family_id: int, seq: int, ifindex: int) -> bytes:
    """Build a wire-format ``ETHTOOL_MSG_STATS_GET`` request for ETH_PHY stats."""
    header_attrs = _pack_nla(
        _ETHTOOL_A_HEADER_DEV_INDEX,
        struct.pack("=I", ifindex),
    )
    groups_bitset = (
        _pack_nla(_ETHTOOL_A_BITSET_NOMASK, b"")
        + _pack_nla(_ETHTOOL_A_BITSET_SIZE, struct.pack("=I", 32))
        + _pack_nla(
            _ETHTOOL_A_BITSET_VALUE,
            struct.pack("=I", 1 << _ETHTOOL_STATS_ETH_PHY),
        )
    )
    attrs = _pack_nla(
        _ETHTOOL_A_STATS_HEADER,
        header_attrs,
        nested=True,
    ) + _pack_nla(
        _ETHTOOL_A_STATS_GROUPS,
        groups_bitset,
        nested=True,
    )
    return _build_genl_message(
        family_id,
        _ETHTOOL_MSG_STATS_GET,
        seq,
        attrs,
        version=_ETHTOOL_GENL_VERSION,
    )


def _unpack_u64_counter(raw: bytes) -> int | None:
    if len(raw) < 8:
        return None
    val = struct.unpack_from("=Q", raw, 0)[0]
    return None if val == _UINT64_MAX else val


def _parse_ethtool_fec_reply(payload: bytes) -> dict[str, int | None]:
    """
    Parse ``ETHTOOL_MSG_FEC_GET`` reply attributes (after ``genlmsghdr``).

    Index 0 of each ``u64`` array is the port-wide total counter. Kernel
    ``UINT64_MAX`` values are mapped to ``None``.
    """
    result: dict[str, int | None] = {}
    for attr_type, attr_val in _iter_nlas(payload):
        if attr_type != _ETHTOOL_A_FEC_STATS:
            continue
        for stat_type, stat_val in _iter_nlas(attr_val):
            if stat_type == _ETHTOOL_A_FEC_STAT_CORRECTED:
                result["fec_corrected_blocks"] = _unpack_u64_counter(stat_val)
            elif stat_type == _ETHTOOL_A_FEC_STAT_UNCORR:
                result["fec_uncorrectable_blocks"] = _unpack_u64_counter(stat_val)
            elif stat_type == _ETHTOOL_A_FEC_STAT_CORR_BITS:
                result["fec_corrected_bits"] = _unpack_u64_counter(stat_val)
    return result


def _parse_ethtool_stats_reply(payload: bytes) -> dict[str, int | None]:
    """
    Parse ``ETHTOOL_MSG_STATS_GET`` reply attributes (after ``genlmsghdr``).

    Extracts standard Ethernet PHY symbol errors (``ETHTOOL_STATS_ETH_PHY`` /
    ``ETHTOOL_A_STATS_ETH_PHY_5_SYM_ERR``) and maps ``UINT64_MAX`` to ``None``.
    """
    result: dict[str, int | None] = {}
    for attr_type, attr_val in _iter_nlas(payload):
        if attr_type != _ETHTOOL_A_STATS_GRP:
            continue
        grp_id: int | None = None
        stat_nests: list[bytes] = []
        for grp_attr_type, grp_attr_val in _iter_nlas(attr_val):
            if grp_attr_type == _ETHTOOL_A_STATS_GRP_ID and len(grp_attr_val) >= 4:
                grp_id = struct.unpack_from("=I", grp_attr_val, 0)[0]
            elif grp_attr_type == _ETHTOOL_A_STATS_GRP_STAT:
                stat_nests.append(grp_attr_val)

        if grp_id != _ETHTOOL_STATS_ETH_PHY:
            continue

        for stat_nest in stat_nests:
            for stat_id, stat_val in _iter_nlas(stat_nest):
                # Ignore 0-byte alignment padding attributes (ETHTOOL_A_STATS_GRP_PAD).
                if len(stat_val) != 8:
                    continue
                if stat_id == _ETHTOOL_A_STATS_ETH_PHY_5_SYM_ERR:
                    result["pcs_symbol_errors"] = _unpack_u64_counter(stat_val)
    return result


def _netlink_exchange(
    sock: socket.socket,
    request: bytes,
    expected_seq: int,
) -> list[bytes]:
    """Send a Generic Netlink request and return reply attribute payloads."""
    sock.send(request)
    payloads: list[bytes] = []

    while True:
        data = sock.recv(_NETLINK_RECV_BUF)
        if not data:
            break

        offset = 0
        total = len(data)
        done = False
        while offset + 16 <= total:
            nl_len, nl_type, nl_flags, nl_seq, _ = struct.unpack_from(
                "=IHHII",
                data,
                offset,
            )
            if nl_len < 16 or offset + nl_len > total:
                done = True
                break

            msg_end = offset + nl_len
            if nl_seq == expected_seq:
                if nl_type == _NLMSG_ERROR:
                    if nl_len >= 20:
                        err_code = struct.unpack_from("=i", data, offset + 16)[0]
                        if err_code < 0:
                            return []
                    done = True
                    break
                if nl_type == _NLMSG_DONE:
                    done = True
                    break
                if nl_len >= 20:
                    payloads.append(data[offset + 20 : msg_end])
                if not (nl_flags & _NLM_F_MULTI):
                    done = True
                    break

            offset += _nl_align(nl_len)

        if done:
            break

    return payloads


def _query_ethtool_counters(netdev: str, ifindex: int) -> dict[str, int | None]:
    """
    Query Linux Generic Netlink ``ethtool`` FEC and ETH_PHY counters for ``ifindex``.

    Gracefully returns an empty dict on non-Linux hosts or any socket/permission
    error (for example ``EOPNOTSUPP``, ``EPERM``, ``EAFNOSUPPORT``, timeout).
    """
    af_netlink = getattr(socket, "AF_NETLINK", None)
    if af_netlink is None:
        return {}

    sock: socket.socket | None = None
    try:
        sock = socket.socket(af_netlink, socket.SOCK_RAW, _NETLINK_GENERIC)
        sock.settimeout(_NETLINK_TIMEOUT_SECONDS)
        sock.bind((0, 0))

        ctrl_payloads = _netlink_exchange(sock, _build_getfamily_request(1), 1)
        family_id: int | None = None
        for payload in ctrl_payloads:
            family_id = _parse_getfamily_reply(payload)
            if family_id is not None:
                break
        if family_id is None:
            return {}

        counters: dict[str, int | None] = {}

        with suppress(OSError):
            fec_payloads = _netlink_exchange(
                sock,
                _build_ethtool_fec_request(family_id, 2, ifindex),
                2,
            )
            for payload in fec_payloads:
                counters.update(_parse_ethtool_fec_reply(payload))

        with suppress(OSError):
            stats_payloads = _netlink_exchange(
                sock,
                _build_ethtool_stats_request(family_id, 3, ifindex),
                3,
            )
            for payload in stats_payloads:
                counters.update(_parse_ethtool_stats_reply(payload))
    except OSError as e:
        logger.debug(
            "Skipping ethtool Generic Netlink query for %s (ifindex=%d): %s",
            netdev,
            ifindex,
            e,
        )
        return {}
    else:
        return counters
    finally:
        if sock is not None:
            with suppress(OSError):
                sock.close()


def _verify_netns_and_ifindex(
    reader: _SysFSReader,
    netdev: str | None,
) -> int | None:
    """
    Verify network namespace alignment and ``ifindex`` identity before issuing
    Generic Netlink queries.
    """
    if not netdev:
        return None

    if reader.uses_host_root:
        self_ns = _read_self_netns()
        host_ns = reader.read_host_init_netns()
        if not self_ns or not host_ns or self_ns != host_ns:
            return None

    sysfs_ifindex = reader.read_counter(f"class/net/{netdev}/ifindex")
    if sysfs_ifindex is None or sysfs_ifindex <= 0:
        return None

    try:
        local_ifindex = socket.if_nametoindex(netdev)
    except OSError:
        return None

    if local_ifindex != sysfs_ifindex:
        return None

    return sysfs_ifindex


# --------------------------------------------------------------------------- #
# Sysfs RDMA adapter & port discovery + counter collection                     #
# --------------------------------------------------------------------------- #
def _is_valid_netdev_name(name: str) -> bool:
    if not name or name.upper() == "N/A":
        return False
    return "/" not in name and not any(ch.isspace() for ch in name)


def _resolve_port_netdev(
    reader: _SysFSReader,
    adapter: str,
    port_num: int,
    total_ports: int,
) -> str | None:
    """Resolve the Linux netdev associated with an RDMA adapter port."""
    ndevs_rel = f"class/infiniband/{adapter}/ports/{port_num}/gid_attrs/ndevs"
    gid_entries = reader.listdir(ndevs_rel)
    if gid_entries:
        sorted_entries = sorted(
            gid_entries,
            key=lambda e: (0, int(e)) if e.isdigit() else (1, e),
        )
        for entry in sorted_entries:
            val = reader.read_text(f"{ndevs_rel}/{entry}")
            if val and _is_valid_netdev_name(val):
                return val

    dev_net_rel = f"class/infiniband/{adapter}/device/net"
    netdevs = [n for n in reader.listdir(dev_net_rel) if _is_valid_netdev_name(n)]
    if not netdevs:
        return None

    expected_dev_port = port_num - 1
    for ndev in netdevs:
        dev_port = reader.read_counter(f"class/net/{ndev}/dev_port")
        if dev_port is None:
            dev_port = reader.read_counter(f"{dev_net_rel}/{ndev}/dev_port")
        if dev_port is not None and dev_port == expected_dev_port:
            return ndev

    if len(netdevs) == 1 and total_ports == 1:
        return netdevs[0]

    for ndev in netdevs:
        phys_port_name = reader.read_text(f"class/net/{ndev}/phys_port_name")
        if phys_port_name is None:
            phys_port_name = reader.read_text(f"{dev_net_rel}/{ndev}/phys_port_name")
        if phys_port_name in (f"p{expected_dev_port}", f"p{port_num}"):
            return ndev

    return None


def _first_valid(*values: int | None) -> int | None:
    for val in values:
        if val is not None:
            return val
    return None


def _read_first_counter(reader: _SysFSReader, paths: tuple[str, ...]) -> int | None:
    for path in paths:
        val = reader.read_counter(path)
        if val is not None:
            return val
    return None


def _read_bytes_counter(
    reader: _SysFSReader,
    word_paths: tuple[str, ...],
    netdev_byte_path: str | None,
) -> int | None:
    """
    Read byte counter prioritizing 64-bit IB/RoCE 4-byte word counters (x4)
    and falling back to raw netdev byte counters (x1).
    """
    for path in word_paths:
        words = reader.read_counter(path)
        if words is not None:
            return words * 4
    if netdev_byte_path is not None:
        return reader.read_counter(netdev_byte_path)
    return None


def _collect_port_counters(
    reader: _SysFSReader,
    *,
    adapter: str,
    port_num: int,
    link_layer: str,
    state: str,
    state_code: int,
    rate_gbps: float | None,
    netdev: str | None,
    pci_bdf: str | None,
) -> RDMAPortCounters:
    port_rel = f"class/infiniband/{adapter}/ports/{port_num}"
    hw = f"{port_rel}/hw_counters"
    cnt = f"{port_rel}/counters"
    cnt_ext = f"{port_rel}/counters_ext"
    is_ethernet = link_layer == "Ethernet"

    ethtool_data: dict[str, int | None] = {}
    if is_ethernet and netdev:
        verified_ifindex = _verify_netns_and_ifindex(reader, netdev)
        if verified_ifindex is not None:
            ethtool_data = _query_ethtool_counters(netdev, verified_ifindex)

    # link_down: prefer 64-bit hw_counters/link_downed or RoCE carrier_down_count
    # over 8-bit saturating counters/link_downed.
    link_down_paths: list[str] = [f"{hw}/link_downed"]
    if is_ethernet and netdev:
        link_down_paths.append(f"class/net/{netdev}/carrier_down_count")
    link_down_paths.append(f"{cnt}/link_downed")
    link_down = _read_first_counter(reader, tuple(link_down_paths))

    # pcs_symbol_errors: prefer 64-bit Generic Netlink ETH_PHY / hw_counters over
    # 16-bit saturating counters/symbol_error.
    pcs_symbol_errors = _first_valid(
        ethtool_data.get("pcs_symbol_errors"),
        _read_first_counter(
            reader,
            (
                f"{hw}/phy_symbol_errors",
                f"{hw}/symbol_error_counter",
                f"{hw}/pcs_symbol_err",
                f"{hw}/symbol_error",
                f"{cnt}/symbol_error",
            ),
        ),
    )

    # Distinct FEC counters: never merge corrected bits into corrected blocks.
    fec_corrected_bits = _first_valid(
        ethtool_data.get("fec_corrected_bits"),
        _read_first_counter(
            reader,
            (
                f"{hw}/rx_corrected_bits",
                f"{hw}/fec_corrected_bits",
            ),
        ),
    )
    fec_corrected_blocks = _first_valid(
        ethtool_data.get("fec_corrected_blocks"),
        _read_first_counter(reader, (f"{hw}/fec_corrected_blocks",)),
    )
    fec_uncorrectable_blocks = _first_valid(
        ethtool_data.get("fec_uncorrectable_blocks"),
        _read_first_counter(reader, (f"{hw}/fec_uncorrectable_blocks",)),
    )

    port_rcv_errors = _read_first_counter(
        reader,
        (f"{hw}/port_rcv_errors", f"{cnt}/port_rcv_errors"),
    )
    port_xmit_discards = _read_first_counter(
        reader,
        (f"{hw}/port_xmit_discards", f"{cnt}/port_xmit_discards"),
    )
    excessive_buffer_overrun_errors = _read_first_counter(
        reader,
        (
            f"{hw}/excessive_buffer_overrun_errors",
            f"{cnt}/excessive_buffer_overrun_errors",
        ),
    )

    np_cnp_sent = reader.read_counter(f"{hw}/np_cnp_sent")
    rp_cnp_handled = reader.read_counter(f"{hw}/rp_cnp_handled")
    out_of_buffer = reader.read_counter(f"{hw}/out_of_buffer")

    # IB/RoCE port_{rcv,xmit}_data report 4-byte octets (x4 bytes), while
    # netdev statistics/{rx,tx}_bytes are already in bytes (x1).
    rx_bytes = _read_bytes_counter(
        reader,
        (
            f"{hw}/port_rcv_data",
            f"{cnt_ext}/port_rcv_data_64",
            f"{cnt}/port_rcv_data",
        ),
        f"class/net/{netdev}/statistics/rx_bytes" if is_ethernet and netdev else None,
    )
    tx_bytes = _read_bytes_counter(
        reader,
        (
            f"{hw}/port_xmit_data",
            f"{cnt_ext}/port_xmit_data_64",
            f"{cnt}/port_xmit_data",
        ),
        f"class/net/{netdev}/statistics/tx_bytes" if is_ethernet and netdev else None,
    )

    counters = RDMAPortCounters(
        adapter=adapter,
        port=port_num,
        link_layer=link_layer,
        state=state,
        state_code=state_code,
        rate_gbps=rate_gbps,
        netdev=netdev,
        pci_bdf=pci_bdf,
        link_down=link_down,
        pcs_symbol_errors=pcs_symbol_errors,
        fec_corrected_bits=fec_corrected_bits,
        fec_corrected_blocks=fec_corrected_blocks,
        fec_uncorrectable_blocks=fec_uncorrectable_blocks,
        port_rcv_errors=port_rcv_errors,
        port_xmit_discards=port_xmit_discards,
        excessive_buffer_overrun_errors=excessive_buffer_overrun_errors,
        np_cnp_sent=np_cnp_sent,
        rp_cnp_handled=rp_cnp_handled,
        out_of_buffer=out_of_buffer,
        rx_bytes=rx_bytes,
        tx_bytes=tx_bytes,
    )
    counters.supported_counters = [
        name for name in CANONICAL_RDMA_COUNTERS if getattr(counters, name) is not None
    ]
    return counters


def _resolve_adapter_pci_bdf(reader: _SysFSReader, adapter: str) -> str | None:
    """
    Resolve the canonical PCI BDF of an InfiniBand adapter from its ``device`` symlink.

    Handles both explicit BDF targets (e.g. ``../../../0000:07:00.0``) and
    parent-relative targets (e.g. ``../..``) under ``/sys/devices/pci...``.
    """
    adapter_rel = f"class/infiniband/{adapter}"
    device_target = reader.readlink(f"{adapter_rel}/device")
    if not device_target:
        return None

    direct_bdf = normalize_pci_bdf(posixpath.basename(device_target.rstrip("/")))
    if direct_bdf:
        return direct_bdf

    adapter_virtual = f"/sys/{adapter_rel}"
    adapter_link = reader.readlink(adapter_rel)
    if adapter_link:
        if adapter_link.startswith("/"):
            adapter_virtual = posixpath.normpath(adapter_link)
        else:
            adapter_virtual = posixpath.normpath(
                posixpath.join(posixpath.dirname(adapter_virtual), adapter_link),
            )

    if device_target.startswith("/"):
        device_virtual = posixpath.normpath(device_target)
    else:
        device_virtual = posixpath.normpath(
            posixpath.join(adapter_virtual, device_target),
        )

    return normalize_pci_bdf(posixpath.basename(device_virtual.rstrip("/")))


def _collect_ports_and_counters(
    host_root: str | None = None,
    sysfs_root: str = "/sys",
) -> list[tuple[RDMAPortInfo, RDMAPortCounters]]:
    if sys.platform != "linux" and sysfs_root == "/sys" and host_root is None:
        return []

    results: list[tuple[RDMAPortInfo, RDMAPortCounters]] = []
    try:
        with _SysFSReader(host_root=host_root, sysfs_root=sysfs_root) as reader:
            adapters = reader.listdir("class/infiniband")
            for adapter in adapters:
                pci_bdf = _resolve_adapter_pci_bdf(reader, adapter)
                if not pci_bdf:
                    # Exclude software RDMA devices (rxe, siw) without a PCI device.
                    continue

                # Exclude SR-IOV virtual functions.
                if reader.exists(f"class/infiniband/{adapter}/device/physfn"):
                    continue

                numa_node = _parse_numa_node(
                    reader.read_text(f"class/infiniband/{adapter}/device/numa_node"),
                )

                port_entries = reader.listdir(f"class/infiniband/{adapter}/ports")
                port_nums = sorted(
                    int(p) for p in port_entries if p.isdigit() and int(p) > 0
                )
                total_ports = len(port_nums)

                for port_num in port_nums:
                    port_rel = f"class/infiniband/{adapter}/ports/{port_num}"
                    state, state_code = _parse_port_state(
                        reader.read_text(f"{port_rel}/state"),
                    )
                    phys_state = _parse_phys_state(
                        reader.read_text(f"{port_rel}/phys_state"),
                    )
                    link_layer = _parse_link_layer(
                        reader.read_text(f"{port_rel}/link_layer"),
                    )
                    rate_gbps = _parse_rate_gbps(
                        reader.read_text(f"{port_rel}/rate"),
                    )
                    netdev = _resolve_port_netdev(
                        reader,
                        adapter,
                        port_num,
                        total_ports,
                    )

                    counters = _collect_port_counters(
                        reader,
                        adapter=adapter,
                        port_num=port_num,
                        link_layer=link_layer,
                        state=state,
                        state_code=state_code,
                        rate_gbps=rate_gbps,
                        netdev=netdev,
                        pci_bdf=pci_bdf,
                    )
                    info = RDMAPortInfo(
                        adapter=adapter,
                        port=port_num,
                        link_layer=link_layer,
                        state=state,
                        state_code=state_code,
                        phys_state=phys_state,
                        rate_gbps=rate_gbps,
                        netdev=netdev,
                        pci_bdf=pci_bdf,
                        numa_node=numa_node,
                        supported_counters=list(counters.supported_counters),
                    )
                    results.append((info, counters))
    except (OSError, ValueError) as e:
        logger.debug(
            "Failed to inspect RDMA sysfs (host_root=%r, sysfs_root=%r): %s",
            host_root,
            sysfs_root,
            e,
        )
        return []

    return results


def detect_rdma_ports(
    host_root: str | None = None,
    sysfs_root: str = "/sys",
) -> list[RDMAPortInfo]:
    """
    Discover physical Linux RDMA (InfiniBand and RoCE) ports.

    Excludes software RDMA adapters (such as ``rxe`` and ``siw``) lacking a PCI
    device symlink and SR-IOV virtual functions exposing ``device/physfn``.
    Returns all physical ports regardless of current link state.

    Args:
        host_root:
            Optional host root mount prefix inspected via ``ReadOnlyHostFS``.
        sysfs_root:
            Sysfs path relative to ``host_root`` (or local filesystem when
            ``host_root`` is None). Defaults to ``"/sys"``.

    Returns:
        List of discovered ``RDMAPortInfo`` objects, or empty list on non-Linux
        hosts with default paths.

    """
    return [
        info
        for info, _ in _collect_ports_and_counters(
            host_root=host_root,
            sysfs_root=sysfs_root,
        )
    ]


def collect_rdma_port_counters(
    host_root: str | None = None,
    sysfs_root: str = "/sys",
) -> list[RDMAPortCounters]:
    """
    Collect physical Linux RDMA port link-health and throughput counters.

    Prioritizes 64-bit vendor ``hw_counters/``, extended counters, netdev
    counters, and Generic Netlink ``ethtool`` stats over narrow saturating
    ``counters/``. Unsupported or ``UINT64_MAX`` counters are reported as
    ``None`` and omitted from ``supported_counters``.

    Args:
        host_root:
            Optional host root mount prefix inspected via ``ReadOnlyHostFS``.
        sysfs_root:
            Sysfs path relative to ``host_root`` (or local filesystem when
            ``host_root`` is None). Defaults to ``"/sys"``.

    Returns:
        List of ``RDMAPortCounters`` objects, or empty list on non-Linux hosts
        with default paths.

    """
    return [
        counters
        for _, counters in _collect_ports_and_counters(
            host_root=host_root,
            sysfs_root=sysfs_root,
        )
    ]


def get_gpu_rdma_affinities(
    gpu_bdfs: list[str],
    rdma_ports: list[RDMAPortInfo],
    sysfs_root: str = "/sys",
    host_root: str | None = None,
) -> list[list[int]]:
    """
    Compute the GPU-to-RDMA-port PCIe topology distance matrix.

    Args:
        gpu_bdfs:
            Ordered list of GPU PCI BDF addresses.
        rdma_ports:
            Ordered list of discovered ``RDMAPortInfo`` entries.
        sysfs_root:
            Sysfs path relative to ``host_root`` (or local filesystem when
            ``host_root`` is None), defaults to ``"/sys"``.
        host_root:
            Optional host root mount prefix inspected via ``ReadOnlyHostFS``.
            Pass the same ``host_root`` used with ``detect_rdma_ports`` when
            running inside a container with a mounted host root filesystem.

    Returns:
        A 2D matrix of shape ``len(gpu_bdfs) x len(rdma_ports)`` with
        ``TopologyDistanceEnum`` integer distances.

    """
    nic_bdfs: list[str | None] = [port.pci_bdf for port in rdma_ports]
    return compute_gpu_nic_distances(
        list(gpu_bdfs),
        nic_bdfs,
        sysfs_root=sysfs_root,
        host_root=host_root,
    )
