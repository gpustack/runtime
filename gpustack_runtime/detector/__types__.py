from __future__ import annotations as __future_annotations__

import copy
import logging
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from functools import lru_cache
from typing import TYPE_CHECKING, Any

from dataclasses_json import dataclass_json

from .. import envs
from ..logging import debug_log_exception, debug_log_warning

if TYPE_CHECKING:
    from types import NotImplementedType

logger = logging.getLogger(__name__)

_monotonic = time.monotonic
"""
The clock the identity cache's time to live is measured on. A module level
indirection, so tests can inject a clock of their own.
"""


class ManufacturerEnum(str, Enum):
    """
    Enum for Manufacturers.
    """

    AMD = "amd"
    """
    Advanced Micro Devices, Inc.
    """
    ASCEND = "ascend"
    """
    Huawei Technologies Co., Ltd.
    """
    BIREN = "biren"
    """
    Shanghai Biren Technology Co., Ltd.
    """
    CAMBRICON = "cambricon"
    """
    Cambricon Technologies Corporation Limited
    """
    DENGLIN = "denglin"
    """
    Denglin Technology Co., Ltd.
    """
    ENFLAME = "enflame"
    """
    Enflame Technology Co., Ltd.
    """
    HYGON = "hygon"
    """
    Chengdu Higon Integrated Circuit Design Co., Ltd.
    """
    ILUVATAR = "iluvatar"
    """
    Shanghai Iluvatar CoreX Semiconductor Co., Ltd.
    """
    INTEL = "intel"
    """
    Intel Corporation
    """
    KUNLUNXIN = "kunlunxin"
    """
    Kunlunxin (Beijing) Technology Co., Ltd.
    """
    METAX = "metax"
    """
    MetaX Integrated Circuits (Shanghai) Co., Ltd.
    """
    MTHREADS = "mthreads"
    """
    Moore Threads Technology Co.,Ltd
    """
    NVIDIA = "nvidia"
    """
    NVIDIA Corporation
    """
    THEAD = "thead"
    """
    T-Head Semiconductor Co., Ltd.
    """
    UNKNOWN = "unknown"
    """
    Unknown Manufacturer
    """

    def __str__(self):
        return self.value


_MANUFACTURER_BACKEND_MAPPING: dict[ManufacturerEnum, str] = {
    ManufacturerEnum.AMD: "rocm",
    ManufacturerEnum.ASCEND: "cann",
    ManufacturerEnum.BIREN: "supa",
    ManufacturerEnum.CAMBRICON: "neuware",
    ManufacturerEnum.DENGLIN: "dl",
    ManufacturerEnum.ENFLAME: "tops",
    ManufacturerEnum.HYGON: "dtk",
    ManufacturerEnum.ILUVATAR: "corex",
    ManufacturerEnum.INTEL: "oneapi",
    ManufacturerEnum.KUNLUNXIN: "xre",
    ManufacturerEnum.METAX: "maca",
    ManufacturerEnum.MTHREADS: "musa",
    ManufacturerEnum.NVIDIA: "cuda",
    ManufacturerEnum.THEAD: "hggc",
}
"""
Mapping of manufacturer to runtime backend,
which should map to the gpustack-runner's backend names.
"""


@lru_cache
def manufacturer_to_backend(manufacturer: ManufacturerEnum) -> str:
    """
    Convert manufacturer to runtime backend,
    e.g., NVIDIA -> cuda, AMD -> rocm.

    This is used to determine the appropriate runtime backend
    based on the device manufacturer.

    Args:
        manufacturer: The manufacturer of the device.

    Returns:
        The corresponding runtime backend.
        Return "unknown" if the manufacturer is unknown.

    """
    backend = _MANUFACTURER_BACKEND_MAPPING.get(manufacturer)
    if backend:
        return backend
    return ManufacturerEnum.UNKNOWN.value


@lru_cache
def backend_to_manufacturer(backend: str) -> ManufacturerEnum:
    """
    Convert runtime backend to manufacturer,
    e.g., cuda -> NVIDIA, rocm -> AMD.

    This is used to determine the device manufacturer
    based on the runtime backend.

    Args:
        backend: The runtime backend.

    Returns:
        The corresponding manufacturer.
        Return ManufacturerEnum.Unknown if the backend is unknown.

    """
    for manufacturer, mapped_backend in _MANUFACTURER_BACKEND_MAPPING.items():
        if mapped_backend == backend:
            return manufacturer
    return ManufacturerEnum.UNKNOWN


class DeviceMemoryStatusEnum(str, Enum):
    """
    Enum for Device Memory Status.
    """

    HEALTHY = "healthy"
    """
    Device is healthy.
    """
    UNHEALTHY = "unhealthy"
    """
    Device is unhealthy.
    """
    UNKNOWN = "unknown"
    """
    Device status is unknown.
    """

    def __str__(self):
        return self.value


@dataclass_json
@dataclass
class Device:
    """
    Device information.
    """

    manufacturer: ManufacturerEnum = ManufacturerEnum.UNKNOWN
    """
    Manufacturer of the device.
    """
    index: int = 0
    """
    Index of the device, as the detector enumerates it by default.
    Driver-physical numbering, which a device node path or a vendor tool needs,
    lives in `appendix` (`minor_number` or `card_id`/`physical_id`), and is
    also used as `index` when `GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY`
    is enabled.
    """
    name: str = ""
    """
    Name of the device.
    """
    uuid: str = ""
    """
    UUID of the device.
    """
    driver_version: str | None = None
    """
    Driver version of the device.
    """
    runtime_version: str | None = None
    """
    Runtime version in major[.minor] of the device.
    """
    runtime_version_original: str | None = None
    """
    Original runtime version string of the device.
    """
    compute_capability: str | None = None
    """
    Compute capability of the device.
    """
    cores: int | None = None
    """
    Total cores of the device.
    """
    cores_utilization: int | float | None = 0
    """
    Core utilization of the device in percentage.
    None if the usage query could not read it, which is not the same as an idle
    device. Most detectors report 0 instead, and only those that can tell the
    two apart report None.
    """
    memory: int = 0
    """
    Total memory of the device in MiB.
    """
    memory_used: int = 0
    """
    Used memory of the device in MiB.
    """
    memory_utilization: float = 0
    """
    Memory utilization of the device in percentage.
    """
    memory_status: DeviceMemoryStatusEnum = DeviceMemoryStatusEnum.UNKNOWN
    """
    Status of the device.
    """
    temperature: int | float | None = None
    """
    Temperature of the device in Celsius.
    """
    power: int | float | None = None
    """
    Power management limit of the device in Watts.
    """
    power_used: int | float | None = None
    """
    Used power of the device in Watts.
    """
    appendix: dict[str, Any] = None
    """
    Appendix information of the device.
    """


Devices = list[Device]
"""
A list of Device objects.
"""


@dataclass_json
@dataclass
class Topology:
    """
    Topology information between devices.
    """

    manufacturer: ManufacturerEnum
    """
    Manufacturer of the devices that this topology applies to.
    """
    devices_distances: list[list[int]]
    """
    A 2D list representing the distances between devices.
    The value at row i and column j represents the distance
    between device i and device j.
    """
    devices_cpu_affinities: list[str]
    """
    A list representing the CPU affinity associated with each device.
    The value at index i represents the CPU set for device i.
    """
    devices_numa_affinities: list[str]
    """
    A list representing the NUMA affinity associated with each device.
    The value at index i represents the Memory set for device i.
    """
    appendices: list[dict[str, Any]]
    """
    Appendices information of devices.
    Each entry corresponds to the device at the same 0-based matrix position
    and contains additional metadata. When present, ``peer_link_counts`` maps
    stringified 0-based peer matrix positions (``str(j)``) to active link counts.
    """

    def __init__(
        self,
        manufacturer: ManufacturerEnum = ManufacturerEnum.UNKNOWN,
        devices_count: int | None = None,
        devices_distances: list[list[int]] | None = None,
        devices_cpu_affinities: list[str] | None = None,
        devices_numa_affinities: list[str] | None = None,
        appendices: list[dict[str, Any]] | None = None,
    ):
        """
        Initialize the Topology object.

        Supports both empty matrix construction with `devices_count` and full
        deserialization via `Topology.from_dict(...)`.

        Args:
            manufacturer:
                Manufacturer of the devices.
            devices_count:
                Count of devices in the topology.
            devices_distances:
                Optional 2D distance matrix.
            devices_cpu_affinities:
                Optional per-device CPU affinity strings.
            devices_numa_affinities:
                Optional per-device NUMA affinity strings.
            appendices:
                Optional per-device metadata dictionaries.

        """
        self.manufacturer = (
            manufacturer
            if isinstance(manufacturer, ManufacturerEnum)
            else ManufacturerEnum(manufacturer)
        )
        if devices_count is None:
            if devices_distances is not None:
                devices_count = len(devices_distances)
            else:
                devices_count = max(
                    len(devices_cpu_affinities or ()),
                    len(devices_numa_affinities or ()),
                    len(appendices or ()),
                    0,
                )

        self.devices_distances = (
            [list(row) for row in devices_distances]
            if devices_distances is not None
            else [[0] * devices_count for _ in range(devices_count)]
        )
        self.devices_cpu_affinities = (
            list(devices_cpu_affinities)
            if devices_cpu_affinities is not None
            else [""] * devices_count
        )
        self.devices_numa_affinities = (
            list(devices_numa_affinities)
            if devices_numa_affinities is not None
            else [""] * devices_count
        )
        self.appendices = (
            [dict(a) if isinstance(a, dict) else {} for a in appendices]
            if appendices is not None
            else [{} for _ in range(devices_count)]
        )

    def stringify(self) -> list[list[str]]:
        """
        Stringify the devices distances and return the maximum width.

        Returns:
            A 2D list representing the devices distances with string values.

        """
        devices_count = len(self.devices_distances)
        devices_info: list[list[str]] = [[] for _ in range(devices_count)]
        for i in range(devices_count):
            devices_info[i] = [
                stringify_devices_distance(d) for d in self.devices_distances[i]
            ]
            devices_info[i] += [
                self.devices_cpu_affinities[i]
                if self.devices_cpu_affinities[i]
                else "N/A",
            ]
            devices_info[i] += [
                self.devices_numa_affinities[i]
                if self.devices_numa_affinities[i]
                else "N/A",
            ]
        return devices_info

    def to_structured_dict(self) -> dict[str, Any]:
        """
        Export a normalized, structured topology summary without altering
        legacy `to_dict()` serialization.

        All matrix axes (`distances[i][j]`, `tiers[i][j]`, `labels[i][j]`) and
        pair lists (`cross_cpu_pairs`, `degraded_pairs`) use 0-based matrix
        positions indexing into `devices`, whereas `devices[i]["index"]` holds
        the vendor/inventory device index (which may be sparse or synthetic).

        Returns:
            A dictionary containing `manufacturer`, `devices`, `distances`,
            `tiers`, `labels`, `cross_cpu_pairs`, and `degraded_pairs`.

        """
        return normalize_topology(self)

    def get_affinities(
        self,
        device_indexes: list[int] | int,
        deduplicate: bool = True,
    ) -> tuple[list[str], list[str]]:
        """
        Get the CPU and NUMA affinities for the given device indexes.

        Args:
            device_indexes:
                A list of device indexes or a single device index.
                If an empty list is provided, return all affinities.
            deduplicate:
                Whether to deduplicate the affinities.
                If True, the returned lists will contain unique affinities only.

        Returns:
            A tuple containing:
            - A list contains the CPU affinities for the given device indexes.
            - A list contains the NUMA affinities for the given device indexes.

        """
        if isinstance(device_indexes, int):
            device_indexes = [device_indexes]

        cpu_affinities: list[str] = []
        numa_affinities: list[str] = []
        if not device_indexes:
            cpu_affinities.extend(self.devices_cpu_affinities)
            numa_affinities.extend(self.devices_numa_affinities)
        else:
            for index in sorted(set(device_indexes)):
                cpu_affinities.append(self.devices_cpu_affinities[index])
                numa_affinities.append(self.devices_numa_affinities[index])

        if deduplicate:
            cpu_affinities = list(set(cpu_affinities))
            numa_affinities = list(set(numa_affinities))
        return cpu_affinities, numa_affinities


class TopologyDistanceEnum(int, Enum):
    """
    Enum for Topology Distance Levels.
    """

    SELF = 0
    """
    Self connection.
    """
    LINK = 5
    """
    Connection traversing with High-Speed Link (e.g., AMD XGMI, Ascend HCCS, NVIDIA NVLink).
    """
    PIX = 10
    """
    Connection traversing at most a single PCIe bridge.
    """
    PXB = 20
    """
    Connection traversing multiple PCIe bridges (without traversing the PCIe Host Bridge).
    """
    PHB = 30
    """
    Connection traversing PCIe as well as a PCIe Host Bridge (typically the CPU).
    """
    NODE = 40
    """
    Connection traversing PCIe and the interconnect between NUMA nodes.
    """
    SYS = 50
    """
    Connection traversing PCIe as well as the SMP interconnect between NUMA nodes (e.g., QPI/UPI).
    """
    UNK = 100
    """
    Unknown connection.
    """


class TopologyTierEnum(str, Enum):
    """
    Normalized interconnect tier between two devices.
    """

    SELF = "self"
    """
    Same physical device.
    """
    FAST = "fast"
    """
    High-speed vendor interconnect (e.g., NVLink, XGMI, HCCS, MTLink, ICNLink).
    """
    SWITCH = "switch"
    """
    Single or multiple PCIe switches (PIX / PXB).
    """
    HOST = "host"
    """
    PCIe Host Bridge (PHB).
    """
    CROSS_CPU = "cross_cpu"
    """
    Cross-NUMA or cross-socket interconnect (NODE / SYS).
    """
    UNKNOWN = "unknown"
    """
    Unknown or unavailable distance.
    """

    def __str__(self):
        return self.value


_MANUFACTURER_FAST_LINK_LABEL: dict[ManufacturerEnum, str] = {
    ManufacturerEnum.AMD: "XGMI",
    ManufacturerEnum.ASCEND: "HCCS",
    ManufacturerEnum.HYGON: "XGMI",
    ManufacturerEnum.METAX: "MetaXLink",
    ManufacturerEnum.MTHREADS: "MTLink",
    ManufacturerEnum.NVIDIA: "NVLink",
    ManufacturerEnum.THEAD: "ICNLink",
}
"""
Vendor-specific fast-link names used when formatting LINK topology labels.
"""


def distance_to_topology_tier(distance: int) -> TopologyTierEnum:
    """
    Map a raw `TopologyDistanceEnum` integer to a normalized `TopologyTierEnum`.

    Args:
        distance:
            The raw distance value between two devices.

    Returns:
        The normalized topology tier.

    """
    match distance:
        case TopologyDistanceEnum.SELF:
            return TopologyTierEnum.SELF
        case TopologyDistanceEnum.LINK:
            return TopologyTierEnum.FAST
        case TopologyDistanceEnum.PIX | TopologyDistanceEnum.PXB:
            return TopologyTierEnum.SWITCH
        case TopologyDistanceEnum.PHB:
            return TopologyTierEnum.HOST
        case TopologyDistanceEnum.NODE | TopologyDistanceEnum.SYS:
            return TopologyTierEnum.CROSS_CPU
        case _:
            return TopologyTierEnum.UNKNOWN


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_device_link_degraded(appendix: dict[str, Any]) -> bool:
    if appendix.get("degraded"):
        return True
    links_count = appendix.get("links_count")
    links_active_count = appendix.get("links_active_count")
    return (
        _is_int(links_count)
        and links_count > 0
        and _is_int(links_active_count)
        and links_active_count < links_count
    )


def _lookup_peer_link_count(appendix: dict[str, Any], peer_index: int) -> int | None:
    peer_counts = appendix.get("peer_link_counts")
    if not isinstance(peer_counts, dict):
        return None
    count = peer_counts.get(str(peer_index))
    if count is None:
        count = peer_counts.get(peer_index)
    return count if _is_int(count) and count > 0 else None


def _pair_link_count(
    appendix_i: dict[str, Any],
    i: int,
    appendix_j: dict[str, Any],
    j: int,
) -> int | None:
    cnt_ij = _lookup_peer_link_count(appendix_i, j)
    cnt_ji = _lookup_peer_link_count(appendix_j, i)
    if cnt_ij is not None and cnt_ji is not None:
        return min(cnt_ij, cnt_ji)
    if cnt_ij is not None:
        return cnt_ij
    if cnt_ji is not None:
        return cnt_ji

    active_i = appendix_i.get("links_active_count")
    active_j = appendix_j.get("links_active_count")
    if _is_int(active_i) and active_i > 0 and _is_int(active_j) and active_j > 0:
        return min(active_i, active_j)
    return None


def _format_topology_label(
    manufacturer: ManufacturerEnum,
    distance: int,
    i: int,
    j: int,
    appendix_i: dict[str, Any],
    appendix_j: dict[str, Any],
) -> str:
    match distance:
        case TopologyDistanceEnum.SELF:
            return "SELF"
        case TopologyDistanceEnum.LINK:
            if manufacturer == ManufacturerEnum.NVIDIA:
                pair_count = _pair_link_count(appendix_i, i, appendix_j, j)
                if pair_count is not None:
                    return f"NV{pair_count}"
                return "NVLink"
            link_label = appendix_i.get("link_label") or appendix_j.get("link_label")
            if isinstance(link_label, str) and link_label:
                return link_label
            return _MANUFACTURER_FAST_LINK_LABEL.get(manufacturer, "LINK")
        case TopologyDistanceEnum.PIX:
            return "PIX"
        case TopologyDistanceEnum.PXB:
            return "PXB"
        case TopologyDistanceEnum.PHB:
            return "PHB"
        case TopologyDistanceEnum.NODE:
            return "NODE"
        case TopologyDistanceEnum.SYS:
            return "SYS"
        case _:
            return "UNK"


def _is_off_diagonal_self_pair(
    dev_i: dict[str, Any],
    dev_j: dict[str, Any],
    has_populated_distances: bool,
) -> bool:
    bdf_i = dev_i.get("bdf")
    bdf_j = dev_j.get("bdf")
    if bdf_i and bdf_j:
        return str(bdf_i).lower() == str(bdf_j).lower()

    parent_i = dev_i.get("parent_uuid")
    parent_j = dev_j.get("parent_uuid")
    if parent_i and parent_j:
        return parent_i == parent_j

    numa_i = dev_i.get("numa_affinity")
    numa_j = dev_j.get("numa_affinity")
    if numa_i and numa_j and numa_i != numa_j:
        return False

    return has_populated_distances


def _is_degraded_pair(
    dist: int,
    dev_i: dict[str, Any],
    dev_j: dict[str, Any],
) -> bool:
    if dist == TopologyDistanceEnum.SELF:
        return False
    if not (dev_i["degraded"] or dev_j["degraded"]):
        return False
    if dist == TopologyDistanceEnum.LINK:
        return True
    # Non-LINK pairs only qualify as degraded high-speed pairs when both cards
    # carry high-speed link hardware and at least one suffered total link loss
    # (0 active lanes) that forced fallback to PCIe/cross-CPU distance.
    links_i = dev_i.get("links_count") or 0
    links_j = dev_j.get("links_count") or 0
    if links_i <= 0 or links_j <= 0:
        return False
    return dev_i.get("links_active_count") == 0 or dev_j.get("links_active_count") == 0


def normalize_topology(topology: Topology) -> dict[str, Any]:
    """
    Build a normalized, structured summary dictionary from a `Topology` object.

    Index-space contract:
        `distances[i][j]`, `tiers[i][j]`, `labels[i][j]`, `cross_cpu_pairs`,
        and `degraded_pairs` all use 0-based matrix positions (`0..len(devices)-1`),
        which directly index into the returned `devices` list and match the
        `str(j)` keys in `topology.appendices[i]["peer_link_counts"]`.
        `devices[i]["index"]` records the vendor/inventory device index, which
        may contain gaps when a device is skipped or synthetic offsets for MIG
        instances.

    Args:
        topology:
            The topology object to normalize.

    Returns:
        A dictionary with keys `manufacturer`, `devices`, `distances`,
        `tiers`, `labels`, `cross_cpu_pairs`, and `degraded_pairs`.

    """
    devices_count = len(topology.devices_distances)
    appendices: list[dict[str, Any]] = [
        topology.appendices[i]
        if i < len(topology.appendices) and isinstance(topology.appendices[i], dict)
        else {}
        for i in range(devices_count)
    ]

    devices: list[dict[str, Any]] = []
    for i in range(devices_count):
        appendix = appendices[i]
        links_count = appendix.get("links_count")
        links_active_count = appendix.get("links_active_count")
        devices.append(
            {
                "index": appendix.get("index", i),
                "bdf": appendix.get("bdf"),
                "uuid": appendix.get("uuid"),
                "parent_uuid": appendix.get("parent_uuid"),
                "name": appendix.get("name"),
                "cpu_affinity": (
                    topology.devices_cpu_affinities[i]
                    if i < len(topology.devices_cpu_affinities)
                    else ""
                ),
                "numa_affinity": (
                    topology.devices_numa_affinities[i]
                    if i < len(topology.devices_numa_affinities)
                    else ""
                ),
                "links_count": links_count if _is_int(links_count) else None,
                "links_active_count": (
                    links_active_count if _is_int(links_active_count) else None
                ),
                "degraded": _is_device_link_degraded(appendix),
            },
        )

    distances = [
        [int(d) for d in topology.devices_distances[i]] for i in range(devices_count)
    ]
    has_populated_distances = any(
        distances[i][j] != TopologyDistanceEnum.SELF
        for i in range(devices_count)
        for j in range(devices_count)
        if i != j
    )
    effective_distances = [
        [
            TopologyDistanceEnum.UNK
            if i != j
            and distances[i][j] == TopologyDistanceEnum.SELF
            and not _is_off_diagonal_self_pair(
                devices[i],
                devices[j],
                has_populated_distances,
            )
            else distances[i][j]
            for j in range(devices_count)
        ]
        for i in range(devices_count)
    ]
    tiers = [
        [distance_to_topology_tier(d).value for d in effective_distances[i]]
        for i in range(devices_count)
    ]
    labels = [
        [
            _format_topology_label(
                topology.manufacturer,
                effective_distances[i][j],
                i,
                j,
                appendices[i],
                appendices[j],
            )
            for j in range(devices_count)
        ]
        for i in range(devices_count)
    ]

    cross_cpu_pairs: list[list[int]] = []
    degraded_pairs: list[list[int]] = []
    for i in range(devices_count):
        for j in range(i + 1, devices_count):
            dist = effective_distances[i][j]
            if dist in (TopologyDistanceEnum.NODE, TopologyDistanceEnum.SYS):
                cross_cpu_pairs.append([i, j])
            if _is_degraded_pair(dist, devices[i], devices[j]):
                degraded_pairs.append([i, j])

    return {
        "manufacturer": str(topology.manufacturer),
        "devices": devices,
        "distances": distances,
        "tiers": tiers,
        "labels": labels,
        "cross_cpu_pairs": cross_cpu_pairs,
        "degraded_pairs": degraded_pairs,
    }


def stringify_devices_distance(distance: int) -> str:
    """
    Stringify the devices distance to a human-readable format.

    Args:
        distance:
            The distance between two devices.

    Returns:
        A string representing the distance.

    """
    match distance:
        case TopologyDistanceEnum.SELF:
            return "X"
        case TopologyDistanceEnum.LINK:
            return "LINK"
        case TopologyDistanceEnum.PIX:
            return "PIX"
        case TopologyDistanceEnum.PXB:
            return "PXB"
        case TopologyDistanceEnum.PHB:
            return "PHB"
        case TopologyDistanceEnum.NODE:
            return "NODE"
        case TopologyDistanceEnum.SYS:
            return "SYS"
        case _:
            return "N/A"


def reduce_devices_distances(
    devices_distances: list[list[int]],
) -> dict[int, list[int]]:
    """
    Reduce the devices distances and return a brief relationship mapping.

    The key of relationship mapping is the device index,
    and the value is device indexes sorted from near to far.

    For example, given 4 devices with the following devices distances:
    `[[0, 10, 20, 30], [10, 0, 15, 25], [20, 15, 0, 5], [30, 25, 5, 0]]`,
    the resulting relationship will be:
    `{0: [1, 2, 3], 1: [0, 2, 3], 2: [3, 1, 0], 3: [2, 1, 0]}`.

    Args:
        devices_distances:
            A 2D list representing the distances between devices.

    Returns:
        A dictionary representing the relationship.

    """
    result: dict[int, list[int]] = {}

    devices_count = len(devices_distances)
    for index in range(devices_count):
        device_indexes = list(range(devices_count))
        distances = zip(device_indexes, devices_distances[index], strict=False)
        sorted_distances = sorted(distances, key=lambda x: x[1])
        sorted_indexes = [device_index for device_index, _ in sorted_distances]
        result[index] = sorted_indexes[1:]

    return result


def index_mig_devices(
    devices: Devices,
    mig_devices: dict[int, list[dict]],
    slots: int,
    reserved: int = 0,
) -> None:
    """
    Number the given cards' MIG devices in place.

    A MIG device carries no driver-side inventory index, so its index is
    synthetic: every card owns a block of `slots` indexes, and the blocks
    start above the largest index the physical cards report. A detector's
    reported index is not necessarily zero-based and contiguous — Ascend
    reports the DCMI logic id — hence the offset is measured from the reported
    indexes instead of the card count. Sizing a block by the slots a card can host, rather
    than by the MIG devices it currently has, keeps a card's numbering
    independent of its neighbours: partitioning one card never renumbers
    another's MIG devices.

    Args:
        devices:
            The detected physical cards, already indexed.
        mig_devices:
            The MIG devices to number, keyed by the enumeration index of the
            card hosting them. Each entry's `index` is the driver slot it was
            found at, which the block offset is added to.
        slots:
            The number of MIG devices a card can host, i.e. the block size.
        reserved:
            The number of card indexes taken even if no detected card reports
            them, e.g. by a card the detector skipped, so that skipping the
            card with the largest index does not renumber the MIG devices.

    """
    base = max(max((dev.index for dev in devices), default=-1) + 1, reserved)
    for dev_idx, migs in mig_devices.items():
        for mig in migs:
            mig["index"] += base + dev_idx * slots


_DEVICE_USAGE_FIELDS = (
    "cores_utilization",
    "memory_used",
    "memory_utilization",
    "memory_status",
    "temperature",
    "power_used",
)
"""
The fields the usage query owns, i.e. everything a detector must re-read to
refresh a device it already knows. `memory_status` belongs to both queries,
mirroring the operator, which reports health from `DetectAccelerator` and
`MonitorAccelerator` alike.
"""


def merge_devices_usage(
    devices: Devices | None,
    usages: Devices | None,
) -> Devices | None:
    """
    Merge the given usage into the given devices in place, matched by UUID.

    The usage query returns devices of its own, keyed by UUID, which this
    joins into the devices to refresh: the operator does the same, its
    `MonitorAccelerator` returning a separate metrics list that every consumer
    joins by device identity and never by index, as an index is not stable
    across a re-detection.

    MIG devices are refreshed as well: they live in the card's
    `appendix["mig_devices"]` and carry their own UUID, so a usage entry
    matching one is merged into that entry.

    Args:
        devices:
            The devices to refresh.
        usages:
            The devices carrying the usage to merge.

    Returns:
        The given devices, refreshed.

    """
    if not devices or not usages:
        return devices

    # The join is only as good as the identities behind it, and a driver
    # answering the same id for every card is how that breaks: taking either
    # entry would write one card's utilization, memory and temperature onto
    # another. An ambiguous id is therefore dropped rather than guessed at,
    # leaving those cards with what the information query read.
    usages_map: dict[str, Device] = {}
    ambiguous_uuids: set[str] = set()
    for usage in usages:
        if not usage.uuid:
            continue
        if usage.uuid in usages_map:
            ambiguous_uuids.add(usage.uuid)
            continue
        usages_map[usage.uuid] = usage
    for uuid in ambiguous_uuids:
        debug_log_warning(
            logger,
            "Skipping usage of uuid %s, reported by more than one device",
            uuid,
        )
        del usages_map[uuid]

    for dev in devices:
        if usage := usages_map.get(dev.uuid):
            for field in _usage_fields_to_merge(usage):
                setattr(dev, field, getattr(usage, field))

        # Keyed by the instance's own UUID, so what lands in a MIG entry is the
        # usage query's reading for that instance -- the entry is written, never
        # read from.
        for mig_dev in (dev.appendix or {}).get("mig_devices") or []:
            if mig_usage := usages_map.get(mig_dev.get("uuid")):
                for field in _usage_fields_to_merge(mig_usage):
                    mig_dev[field] = getattr(mig_usage, field)

    return devices


def _usage_fields_to_merge(usage: Device) -> tuple[str, ...]:
    """
    Select the fields of the given usage entry that are worth writing over a device.

    Args:
        usage:
            The device carrying the usage to merge.

    Returns:
        The names of the fields to copy.

    """
    if usage.memory_status != DeviceMemoryStatusEnum.UNKNOWN:
        return _DEVICE_USAGE_FIELDS

    # No vendor's health helper returns UNKNOWN: they answer HEALTHY or
    # UNHEALTHY, and HEALTHY when the check is switched off. So an entry carrying
    # UNKNOWN never read health, and writing it would erase the verdict the
    # information query found -- which the CLI renders as ERR, exactly as it
    # renders UNHEALTHY.
    return tuple(field for field in _DEVICE_USAGE_FIELDS if field != "memory_status")


def _clear_health_verdict(devices: Devices) -> None:
    """
    Drop the health verdict of the given devices, in place.

    A verdict read when the devices were detected says nothing about them
    now, and the refresh that could have confirmed it failed. So the devices
    are served as inventory, with no verdict, rather than with one that went
    stale.

    Args:
        devices:
            The devices to drop the verdict of.

    """
    for dev in devices:
        dev.memory_status = DeviceMemoryStatusEnum.UNKNOWN
        # A MIG device is an entry of the card's appendix, and carries its own
        # verdict, which the CLI reports as well.
        for mig_dev in (dev.appendix or {}).get("mig_devices") or []:
            mig_dev["memory_status"] = DeviceMemoryStatusEnum.UNKNOWN


def _identity_only(devices: Devices | None) -> Devices | None:
    """
    Copy devices without the live metrics returned by a combined detection.

    The health verdict belongs to the identity and is retained. MIG entries
    receive the same treatment as their parent devices.
    """
    if devices is None:
        return None
    devices = copy.deepcopy(devices)
    for dev in devices:
        dev.cores_utilization = 0
        dev.memory_used = 0
        dev.memory_utilization = 0
        dev.temperature = None
        dev.power_used = None
        for mig_dev in (dev.appendix or {}).get("mig_devices") or []:
            mig_dev["cores_utilization"] = 0
            mig_dev["memory_used"] = 0
            mig_dev["memory_utilization"] = 0
            mig_dev["temperature"] = None
            mig_dev["power_used"] = None
    return devices


@dataclass
class _IdentityCacheEntry:
    """
    A cached device identity and the moment it expires.
    """

    devices: Devices
    """
    The detected identity, handed out as a copy.
    """

    expires_at: float
    """
    The clock reading after which the identity is stale.
    """


class _RefreshFlight:
    """
    One identity refresh of a manufacturer.

    A flight carries its own completion, so a caller that joined it takes
    that flight's outcome, whatever a later flight does.
    """

    def __init__(self, stale: Devices | None = None):
        self.done = threading.Event()
        self.devices: Devices | None = None
        self.error: BaseException | None = None
        self.combined_attempted = False
        """
        Whether this flight tried to fetch identity and usage together.
        """
        self.usage_refreshed = False
        """
        Whether the detection query also fetched usage, so its callers do not
        need a separate usage query.
        """
        self.stale = stale
        """
        The last good identity when the flight started: the fallback a failed
        flight owes its callers.
        """

    def complete(self, devices: Devices | None, error: BaseException | None) -> None:
        """
        Complete the flight with the devices it detected or the error it
        raised.

        Args:
            devices:
                The devices the flight detected, empty when it detected none.
            error:
                The exception the flight raised, None when it succeeded.

        """
        self.devices = devices
        self.error = error
        self.done.set()

    def outcome(self) -> Devices | None:
        """
        Return the devices the flight detected, or the last good identity
        when the flight failed.

        The last good identity is served without its health verdict: the
        verdict was read when the identity was detected, and the refresh that
        could have confirmed it failed.

        Returns:
            The devices to serve, as a copy.

        Raises:
            The exception the flight raised, when no identity is cached to
            fall back on.

        """
        if self.error is not None:
            if self.stale is None:
                raise self.error
            # The last good identity is better than nothing, and the next call
            # retries the detection.
            devices = copy.deepcopy(self.stale)
            _clear_health_verdict(devices)
            return devices
        return copy.deepcopy(self.devices)


class _VendorIdentityState:
    """
    The identity cache state of one manufacturer.

    The condition guards the entry and the live flight. A refresh runs
    outside the lock, so a wedged vendor delays only the callers waiting for
    that vendor.
    """

    def __init__(self):
        self.condition = threading.Condition()
        self.entry: _IdentityCacheEntry | None = None
        self.flight: _RefreshFlight | None = None
        """
        The refresh running now, if any. A caller that finds one joins it
        rather than starting a second detection of the same vendor.
        """


class _IdentityCache:
    """
    The process wide cache of detected device identities.

    One state per manufacturer, so a slow refresh of one vendor delays only
    the callers waiting for that vendor.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._states: dict[ManufacturerEnum, _VendorIdentityState] = {}

    def state(self, manufacturer: ManufacturerEnum) -> _VendorIdentityState:
        """
        Return the cache state of the given manufacturer.

        Args:
            manufacturer:
                The manufacturer to take the state of.

        Returns:
            The state of the manufacturer.

        """
        with self._lock:
            state = self._states.get(manufacturer)
            if state is None:
                state = _VendorIdentityState()
                self._states[manufacturer] = state
            return state

    def reset(self) -> None:
        """
        Drop every cached identity.
        """
        with self._lock:
            self._states.clear()

    def _detect_identity(
        self,
        detector: Detector,
        usage: bool,
        flight: _RefreshFlight | None = None,
    ) -> tuple[Devices | None, bool]:
        if usage:
            if flight is not None:
                flight.combined_attempted = True
            devices = detector._detect_combined()  # noqa: SLF001
            if devices is not NotImplemented:
                return devices, True
            if flight is not None:
                flight.combined_attempted = False
        return detector.detect_info(), False

    def _with_usage(
        self,
        detector: Detector,
        devices: Devices | None,
        usage: bool,
        usage_refreshed: bool,
        combined_failed: bool = False,
    ) -> Devices | None:
        if not usage:
            return _identity_only(devices)
        if devices and not usage_refreshed and not combined_failed:
            try:
                detector.detect_usage(devices)
            except Exception:
                # The inventory is already in hand, and a card exists whether or
                # not its metrics could be read. Letting this propagate costs
                # every device of the vendor -- detect_devices logs and moves on
                # -- so a host with eight healthy cards reports none because one
                # metric query failed. The usage fields keep what the
                # information query read.
                debug_log_exception(
                    logger,
                    "Failed to fetch %s devices usage, reporting information only",
                    detector.manufacturer,
                )
        return devices

    def identity(
        self,
        detector: Detector,
        ttl: float,
        usage: bool = False,
    ) -> Devices | None:
        """
        Return the devices of the given detector, from the cache when the
        identity is still fresh.

        The identity is handed out as a copy: the usage merge writes into the
        devices it is given, so a shared object would let one caller
        contaminate the cache.

        A fresh identity is served with the health verdict it was detected
        with. A stale one is served without any verdict: the refresh that
        could have confirmed it failed, so the last good identity stands for
        the inventory only.

        Args:
            detector:
                The detector to take the identity of.
            ttl:
                The time to live of a cached identity, in seconds.
                Zero disables the cache.
            usage:
                Whether to fetch usage as well. A combined detection can fetch
                identity and usage in the same refresh flight.

        Returns:
            The detected devices, or None if there is none.

        Raises:
            The exception the detection raised, when the cache holds no
            identity to fall back on. An interruption propagates to the caller
            that asked for the detection, and the waiters of the same refresh
            get its outcome.

        """
        if ttl <= 0:
            # The cache is disabled: the devices are detected on every call.
            devices, usage_refreshed = self._detect_identity(detector, usage)
            return self._with_usage(detector, devices, usage, usage_refreshed)

        state = self.state(detector.manufacturer)
        fresh = False
        owner = False
        devices: Devices | None = None
        with state.condition:
            entry = state.entry
            if entry is not None and _monotonic() < entry.expires_at:
                devices = copy.deepcopy(entry.devices)
                fresh = True
                flight = None
            else:
                flight = state.flight
                if flight is not None:
                    # A refresh is running: join it, so the callers of one vendor
                    # share one detection. The flight carries its own completion,
                    # so a later flight cannot postpone this caller's outcome.
                    state.condition.wait_for(flight.done.is_set)
                    devices = flight.outcome()
                else:
                    # No refresh is running: start one. The last good identity is
                    # the fallback the flight owes its callers when it fails.
                    flight = _RefreshFlight(
                        stale=entry.devices if entry is not None else None,
                    )
                    state.flight = flight
                    owner = True

        if fresh:
            return self._with_usage(detector, devices, usage, False)
        if not owner:
            return self._with_usage(
                detector,
                devices,
                usage,
                flight.usage_refreshed,
                combined_failed=(
                    flight.combined_attempted and flight.error is not None
                ),
            )

        # The detection runs outside the lock: a wedged vendor must not hold
        # the cache for the other vendors.
        error: BaseException | None = None
        try:
            devices, flight.usage_refreshed = self._detect_identity(
                detector,
                usage,
                flight,
            )
        except Exception as e:
            debug_log_exception(
                logger,
                "Failed to detect %s devices identity, keeping the last known one",
                detector.manufacturer,
            )
            error = e
        except BaseException as e:
            # An interruption settles the flight as well: a flight left
            # pending blocks every later caller of the vendor forever. The
            # interruption keeps propagating to the thread that asked for the
            # detection, while the waiters get the flight's outcome.
            debug_log_exception(
                logger,
                "Interrupted while detecting %s devices identity",
                detector.manufacturer,
            )
            error = e
            raise
        finally:
            with state.condition:
                if error is None and devices:
                    # Only a non empty identity is cached: one enumeration glitch
                    # must not pin an empty inventory for the time to live.
                    state.entry = _IdentityCacheEntry(
                        devices=_identity_only(devices),
                        expires_at=_monotonic() + ttl,
                    )
                flight.complete(devices, error)
                state.flight = None
                state.condition.notify_all()
        return self._with_usage(
            detector,
            flight.outcome(),
            usage,
            flight.usage_refreshed,
            combined_failed=flight.combined_attempted and flight.error is not None,
        )


_IDENTITY_CACHE = _IdentityCache()
"""
The process wide cache of detected device identities.
"""


def _identity_cache_ttl() -> float:
    """
    Return the time to live of a cached device identity, in seconds.

    Zero disables the cache. The environment variable is read once per
    process, so it must be set before the first detection.

    Returns:
        The time to live, in seconds.

    """
    return float(envs.GPUSTACK_RUNTIME_DETECT_INFO_CACHE_TTL)


def _reset_identity_cache() -> None:
    """
    Drop every cached device identity.
    """
    _IDENTITY_CACHE.reset()


class Detector(ABC):
    """
    Base class for all detectors.
    """

    manufacturer: ManufacturerEnum = ManufacturerEnum.UNKNOWN
    """
    Manufacturer of the detector.
    """

    @staticmethod
    @abstractmethod
    def is_supported() -> bool:
        """
        Check if the detector is supported on the current environment.

        Returns:
            True if supported, False otherwise.

        """
        raise NotImplementedError

    def __init__(self, manufacturer: ManufacturerEnum):
        self.manufacturer = manufacturer

    @property
    def backend(self) -> str:
        """
        The backend name of the detector, e.g., 'cuda', 'rocm'.
        """
        return manufacturer_to_backend(self.manufacturer)

    @property
    def name(self) -> str:
        """
        The name of the detector, e.g., 'nvidia', 'amd'.
        """
        return str(self.manufacturer)

    @abstractmethod
    def detect_info(self) -> Devices | None:
        """
        Detect devices' inventory, without usage metrics.

        Returns:
            A list of detected Device objects, or None if not supported.

        """
        raise NotImplementedError

    @abstractmethod
    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Fetch the usage of the given devices, merged into them in place.

        Args:
            devices:
                The devices to refresh, matched by UUID, MIG entries in
                ``appendix["mig_devices"]`` included.
                If None, detects the devices' information first.

        Returns:
            The devices carrying usage, or None if not supported.

        """
        raise NotImplementedError

    def _detect_combined(self) -> Devices | None | NotImplementedType:
        """
        Detect inventory and usage in one query when the vendor tool supports it.

        Returns:
            The detected devices, or NotImplemented to use separate information
            and usage queries.

        """
        return NotImplemented

    def detect(self, usage: bool = True) -> Devices | None:
        """
        Detect devices and return a list of Device objects.

        The identity of the devices is cached process wide, per manufacturer,
        so a repeated collection pays only the usage query. The usage is read
        on every call, and so is the health it carries.

        Args:
            usage:
                Whether to fetch the devices' usage as well.

        Returns:
            A list of detected Device objects, or None if detection fails.

        """
        return _IDENTITY_CACHE.identity(
            self,
            _identity_cache_ttl(),
            usage=usage,
        )

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get the Topology object between the given devices.

        Args:
            devices:
                A list of Device objects.

        Returns:
            A Topology object, or None if not supported.

        """
        return None
