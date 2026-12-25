from __future__ import annotations as __future_annotations__

import logging

from .. import envs
from ..logging import debug_log_exception
from .__types__ import (
    Detector,
    Device,
    DeviceMemoryStatusEnum,
    Devices,
    ManufacturerEnum,
    Topology,
    TopologyDistanceEnum,
    TopologyTierEnum,
    backend_to_manufacturer,
    distance_to_topology_tier,
    manufacturer_to_backend,
    normalize_topology,
    reduce_devices_distances,
)
from .__utils__ import str_range_to_list
from .amd import AMDDetector
from .ascend import AscendDetector
from .cambricon import CambriconDetector
from .denglin import DenglinDetector
from .hygon import HygonDetector
from .iluvatar import IluvatarDetector
from .intel import IntelDetector
from .metax import MetaXDetector
from .mthreads import MThreadsDetector
from .nvidia import NVIDIADetector
from .rdma import (
    CANONICAL_RDMA_COUNTERS,
    RDMAPortCounters,
    RDMAPortInfo,
    collect_rdma_port_counters,
    detect_rdma_ports,
    get_gpu_rdma_affinities,
)
from .thead import THeadDetector

logger = logging.getLogger(__package__)

_DETECTORS: list[Detector] = [
    AMDDetector(),
    AscendDetector(),
    CambriconDetector(),
    DenglinDetector(),
    HygonDetector(),
    IluvatarDetector(),
    IntelDetector(),
    MetaXDetector(),
    MThreadsDetector(),
    NVIDIADetector(),
    THeadDetector(),
]
"""
List of all detectors.
"""

_DETECTORS_MAP: dict[ManufacturerEnum, Detector] = {
    det.manufacturer: det for det in _DETECTORS
}
"""
Mapping from manufacturer to detector.
"""


def supported_list() -> list[Detector]:
    """
    Return supported detectors.

    Returns:
        A list of supported detectors.

    """
    return [det for det in _DETECTORS if det.is_supported()]


def available_manufacturers() -> list[ManufacturerEnum]:
    """
    Get a list of available manufacturers,
    regardless of whether they are supported or not.

    Returns:
        A list of available manufacturers.

    """
    return list(_DETECTORS_MAP.keys())


def supported_manufacturers() -> list[ManufacturerEnum]:
    """
    Get a list of supported manufacturers,
    must be supported in the current environment.

    Returns:
        A list of supported manufacturers.

    """
    return [det.manufacturer for det in _DETECTORS if det.is_supported()]


def available_backends() -> list[str]:
    """
    Get a list of available backends,
    regardless of whether they are supported or not.

    Returns:
        A list of available backends.

    """
    return [manufacturer_to_backend(manu) for manu in _DETECTORS_MAP]


def _is_backend_available(det: Detector) -> bool:
    if not det.is_supported():
        return False
    try:
        return bool(det.detect(usage=False))
    except Exception:
        debug_log_exception(logger, "Failed to detect devices for %s", det.name)
        return False


def detect_backend(
    fast: bool = True,
    manufacturer: ManufacturerEnum = None,
) -> str | list[str]:
    """
    Detect all supported backend.

    Args:
        fast:
            If True, return the first detected backend.
            Otherwise, return a list of all detected backends.
        manufacturer:
            Manufacturer to filter the detection, implies `fast=True`.
            If None, detect all available manufacturers.

    Returns:
        A string of the detected backend if `fast` is True and a backend is found.
        A list of detected backends if `fast` is False.

    """
    if manufacturer:
        det = _DETECTORS_MAP.get(manufacturer)
        if det and _is_backend_available(det):
            return det.backend
        return ""

    backends: list[str] = []

    for det in _DETECTORS:
        if not _is_backend_available(det):
            continue

        if fast:
            return det.backend

        backends.append(det.backend)

    return backends


def detect_devices(
    fast: bool = True,
    manufacturer: ManufacturerEnum = None,
    usage: bool = True,
) -> Devices:
    """
    Detect all available devices.

    Args:
        fast:
            If True, return devices from the first supported detector.
            Otherwise, return devices from all supported detectors.
        manufacturer:
            Manufacturer to filter the detection, implies `fast=True`.
            If None, detect all available manufacturers.
        usage:
            If True, fetch the devices' usage as well.

    Returns:
        A list of detected devices.
        Empty list if no devices are found.

    Raises:
        If detection fails for the target detector specified by the `GPUSTACK_RUNTIME_DETECT` environment variable.

    """
    if manufacturer:
        det = _DETECTORS_MAP.get(manufacturer)
        if det and det.is_supported():
            try:
                return det.detect(usage=usage)
            except Exception:
                detect_target = envs.GPUSTACK_RUNTIME_DETECT.lower()
                if detect_target == det.name:
                    raise
                debug_log_exception(logger, "Failed to detect devices for %s", det.name)
        return []

    devices: Devices = []

    for det in _DETECTORS:
        if not det.is_supported():
            continue

        try:
            if devs := det.detect(usage=usage):
                devices.extend(devs)
            if fast and devices:
                return devices
        except Exception:
            detect_target = envs.GPUSTACK_RUNTIME_DETECT.lower()
            if detect_target == det.name:
                raise
            debug_log_exception(logger, "Failed to detect devices for %s", det.name)

    return devices


def get_devices_topologies(
    devices: Devices | None = None,
    fast: bool = True,
    manufacturer: ManufacturerEnum = None,
) -> list[Topology]:
    """
    Get the topology information of the given devices.

    Args:
        devices:
            A list of devices to get the topology information from.
            If None, detects devices automatically.
        fast:
            If True, return topologies from the first supported detector.
            Otherwise, return topologies from all supported detectors.
            Only works when `devices` is None.
        manufacturer:
            Manufacturer to filter the detection.
            If None, detect all available manufacturers.

    Returns:
        A list of Topology objects for each manufacturer group.

    """
    group = False
    if not devices:
        # Topology keys off identity and the appendix only, so the usage query
        # is not worth its cost here.
        devices = detect_devices(fast=fast, manufacturer=manufacturer, usage=False)
        if not devices:
            return []
        group = not fast

    # Group devices by manufacturer.
    if group:
        group_devices = group_devices_by_manufacturer(devices)
    else:
        group_devices = {devices[0].manufacturer: devices}

    # Get topology for each group.
    topologies: list[Topology] = []

    for manu, devs in group_devices.items():
        det = _DETECTORS_MAP.get(manu)
        if det is not None:
            try:
                topo = det.get_topology(devs)
                if topo:
                    _backfill_topology_identities(topo, devs)
                    topologies.append(topo)
            except Exception:
                detect_target = envs.GPUSTACK_RUNTIME_DETECT.lower()
                if detect_target == det.name:
                    raise
                debug_log_exception(logger, "Failed to get topology for %s", det.name)

    return topologies


def _normalize_topology_bdf(bdf: object) -> str:
    if bdf is None:
        return ""
    if isinstance(bdf, bytes):
        bdf = bdf.decode("utf-8", errors="ignore")
    if not isinstance(bdf, str):
        return ""
    text = bdf.strip().lower()
    if not text:
        return ""
    parts = text.split(":")
    if len(parts) != 3:
        return ""
    domain_s, bus_s, dev_func = parts
    try:
        domain = int(domain_s, 16)
        bus = int(bus_s, 16)
        if "." in dev_func:
            dev_s, func_s = dev_func.split(".", 1)
            dev_num = int(dev_s, 16)
            func_num = int(func_s, 16)
        else:
            dev_num = int(dev_func, 16)
            func_num = 0
    except ValueError:
        return ""
    if domain < 0 or not (
        0 <= bus <= 0xFF and 0 <= dev_num <= 0x1F and 0 <= func_num <= 7
    ):
        return ""
    return f"{domain:04x}:{bus:02x}:{dev_num:02x}.{func_num:x}"


def _backfill_topology_identities(topo: Topology, devs: Devices) -> None:
    """
    Backfill missing per-device physical identity keys into `topo.appendices`
    from the input devices so every vendor exposes consistent correlation
    metadata in `to_structured_dict()`.
    """
    if len(topo.devices_distances) != len(devs):
        return
    while len(topo.appendices) < len(devs):
        topo.appendices.append({})

    for i, dev in enumerate(devs):
        if not isinstance(topo.appendices[i], dict):
            topo.appendices[i] = {}
        topo_appendix = topo.appendices[i]
        dev_appendix = dev.appendix or {}

        topo_appendix.setdefault("index", dev.index)
        if not topo_appendix.get("bdf"):
            raw_bdf = dev_appendix.get("bdf")
            if raw_bdf is None:
                raw_bdf = dev_appendix.get("pci_bdf")
            bdf = _normalize_topology_bdf(raw_bdf)
            if bdf:
                topo_appendix["bdf"] = bdf
        if not topo_appendix.get("uuid") and dev.uuid:
            topo_appendix["uuid"] = dev.uuid
        if not topo_appendix.get("name") and dev.name:
            topo_appendix["name"] = dev.name
        if not topo_appendix.get("parent_uuid") and dev_appendix.get("parent_uuid"):
            topo_appendix["parent_uuid"] = dev_appendix["parent_uuid"]


def group_devices_by_manufacturer(
    devices: Devices | None,
) -> dict[ManufacturerEnum, Devices]:
    """
    Group devices by their manufacturer.

    Args:
        devices:
            A list of devices to be grouped.

    Returns:
        A dictionary mapping each manufacturer to its corresponding list of devices.

    """
    group_devices: dict[ManufacturerEnum, Devices] = {}
    for dev in devices or []:
        if dev.manufacturer not in group_devices:
            group_devices[dev.manufacturer] = []
        group_devices[dev.manufacturer].append(dev)
    return group_devices


def filter_devices_by_manufacturer(
    devices: Devices | None,
    manufacturer: ManufacturerEnum,
) -> Devices:
    """
    Filter devices by their manufacturer.

    Args:
        devices:
            A list of devices to be filtered.
        manufacturer:
            The manufacturer to filter by.

    Returns:
        A list of devices that match the specified manufacturer.

    """
    return [dev for dev in devices or [] if dev.manufacturer == manufacturer]


def expand_mig_devices(devices: Devices | None) -> Devices:
    """
    Replace every MIG-partitioned card with its MIG devices.

    Detection reports the physical card and carries its MIG devices in the
    `mig_devices` appendix, because where a partitioner (e.g. the GPUStack
    Operator's device manager) owns MIG, the instances come and go and the
    card is the only stable inventory item. Callers that address MIG devices
    themselves need them as devices instead: a MIG-enabled card cannot run a
    workload, only its instances can.

    A MIG-enabled card with no instances is kept as-is: there is nothing to
    address yet, and dropping it would make the card disappear from the
    inventory.

    Args:
        devices:
            A list of devices to be expanded.

    Returns:
        A list of devices where MIG-partitioned cards are substituted by their
        MIG devices.

    """
    expanded: Devices = []
    for dev in devices or []:
        mig_devs = (dev.appendix or {}).get("mig_devices")
        if not mig_devs:
            expanded.append(dev)
            continue
        expanded.extend(
            Device(manufacturer=dev.manufacturer, **mig_dev) for mig_dev in mig_devs
        )
    return expanded


__all__ = [
    "CANONICAL_RDMA_COUNTERS",
    "Device",
    "DeviceMemoryStatusEnum",
    "Devices",
    "ManufacturerEnum",
    "RDMAPortCounters",
    "RDMAPortInfo",
    "Topology",
    "TopologyDistanceEnum",
    "TopologyTierEnum",
    "available_backends",
    "available_manufacturers",
    "backend_to_manufacturer",
    "collect_rdma_port_counters",
    "detect_backend",
    "detect_devices",
    "detect_rdma_ports",
    "distance_to_topology_tier",
    "expand_mig_devices",
    "filter_devices_by_manufacturer",
    "get_devices_topologies",
    "get_gpu_rdma_affinities",
    "group_devices_by_manufacturer",
    "manufacturer_to_backend",
    "normalize_topology",
    "reduce_devices_distances",
    "str_range_to_list",
    "supported_list",
    "supported_manufacturers",
]
