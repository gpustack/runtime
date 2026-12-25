from __future__ import annotations as __future_annotations__

import contextlib
import logging
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from .. import envs
from ..logging import debug_log_exception, debug_log_warning
from . import DeviceMemoryStatusEnum, pymtml
from .__types__ import (
    Detector,
    Device,
    Devices,
    ManufacturerEnum,
    Topology,
    TopologyDistanceEnum,
    merge_devices_usage,
)
from .__utils__ import (
    PCIDevice,
    bitmask_to_str,
    byte_to_mebibyte,
    get_numa_node_by_bdf,
    get_numa_nodeset_size,
    get_pci_devices,
    get_utilization,
    map_numa_node_to_cpu_affinity,
)

logger = logging.getLogger(__name__)

_TOPOLOGY_DISTANCE_MAPPING: dict[int, int] = {
    pymtml.MTML_TOPOLOGY_INTERNAL: TopologyDistanceEnum.SELF,
    pymtml.MTML_TOPOLOGY_SINGLE: TopologyDistanceEnum.PIX,  # Traversing via a single PCIe bridge.
    pymtml.MTML_TOPOLOGY_MULTIPLE: TopologyDistanceEnum.PXB,  # Traversing via multiple PCIe bridges without PCIe Host Bridge.
    pymtml.MTML_TOPOLOGY_HOSTBRIDGE: TopologyDistanceEnum.PHB,  # Traversing via a PCIe Host Bridge.
    pymtml.MTML_TOPOLOGY_NODE: TopologyDistanceEnum.NODE,  # Traversing across NUMA nodes.
    pymtml.MTML_TOPOLOGY_SYSTEM: TopologyDistanceEnum.SYS,  # Traversing via SMP interconnect across other NUMA nodes.
}
"""
Mapping of MThreads topology types to distance values.
"""


class MThreadsDetector(Detector):
    """
    Detect MThreads GPUs.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check if the MThreads detector is supported.

        Returns:
            True if supported, False otherwise.

        """
        supported = False
        if envs.GPUSTACK_RUNTIME_DETECT.lower() not in ("auto", "mthreads"):
            logger.debug("MThreads detection is disabled by environment variable")
            return supported

        pci_devs = MThreadsDetector.detect_pci_devices()
        if not pci_devs and not envs.GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK:
            logger.debug("No MThreads PCI devices found")
            return supported

        try:
            pymtml.mtmlLibraryInit()
            supported = True
        except Exception:
            debug_log_exception(logger, "Failed to initialize MTML")

        return supported

    @staticmethod
    @lru_cache(maxsize=1)
    def detect_pci_devices() -> dict[str, PCIDevice]:
        # See https://pcisig.com/membership/member-companies?combine=Moore+Threads.
        pci_devs = get_pci_devices(vendor="0x1ed5")
        if not pci_devs:
            return {}
        return {dev.address: dev for dev in pci_devs}

    def __init__(self):
        super().__init__(ManufacturerEnum.MTHREADS)

    def detect_info(self) -> Devices | None:
        """
        Detect MThreads GPUs' inventory using pymtml, without usage metrics.

        Returns:
            A list of detected MThreads GPU devices,
            or None if not supported.

        Raises:
            If there is an error during detection.

        """
        if not self.is_supported():
            return None

        ret: Devices = []

        system = None
        try:
            pymtml.mtmlLibraryInit()
            system = pymtml.mtmlLibraryInitSystem()
            sys_driver_ver = pymtml.mtmlSystemGetDriverVersion(system)
            dev_count = pymtml.mtmlLibraryCountDevice()
            for dev_idx in range(dev_count):
                dev_index = dev_idx

                dev_uuid = ""
                dev_name = ""
                dev_cores = 0
                dev_pci_info = None
                dev = pymtml.mtmlLibraryInitDeviceByIndex(dev_idx)
                try:
                    # No virtRole filter is applied: whatever the driver
                    # enumerates is reported. This used to read the device
                    # property and skip a MTML_VIRT_ROLE_HOST_VIRTDEVICE card
                    # whose `mpcCap` was not MTML_MPC_TYPE_INSTANCE -- a field
                    # c_mtmlDeviceProperty_t does not have, so the read raised
                    # AttributeError and failed the whole detect pass instead.
                    # The operator skips GUEST_VIRTDEVICE instead; reporting
                    # every role is a deliberate divergence from it.
                    dev_uuid = pymtml.mtmlDeviceGetUUID(dev)
                    dev_name = pymtml.mtmlDeviceGetName(dev)
                    dev_cores = pymtml.mtmlDeviceCountGpuCores(dev)
                    dev_pci_info = pymtml.mtmlDeviceGetPciInfo(dev)
                finally:
                    pymtml.mtmlLibraryFreeDevice(dev)

                # MTML binds no power *limit* call, only the power *usage* the
                # usage query reads, so the device carries no power limit.

                dev_mem = 0
                dev_mem_status = DeviceMemoryStatusEnum.UNKNOWN
                with pymtml.mtmlMemoryContext(dev) as devmem:
                    dev_mem = byte_to_mebibyte(  # byte to MiB
                        pymtml.mtmlMemoryGetTotal(devmem),
                    )
                    dev_mem_status = _get_memory_status(devmem)

                dev_bdf = f"{dev_pci_info.segment:04x}:{dev_pci_info.bus:02x}:{dev_pci_info.device:02x}.0"

                dev_numa = get_numa_node_by_bdf(dev_bdf)
                if not dev_numa:
                    with contextlib.suppress(pymtml.MTMLError):
                        dev_node_affinity = (
                            pymtml.mtmlDeviceGetMemoryAffinityWithinNode(
                                dev,
                                get_numa_nodeset_size(),
                            )
                        )
                        dev_numa = bitmask_to_str(list(dev_node_affinity))

                dev_appendix = {
                    "bdf": dev_bdf,
                }
                if dev_numa:
                    dev_appendix["numa"] = dev_numa

                ret.append(
                    Device(
                        manufacturer=self.manufacturer,
                        index=dev_index,
                        uuid=dev_uuid,
                        name=dev_name,
                        driver_version=sys_driver_ver,
                        cores=dev_cores,
                        memory=dev_mem,
                        memory_status=dev_mem_status,
                        appendix=dev_appendix,
                    ),
                )

        except pymtml.MTMLError:
            debug_log_exception(logger, "Failed to fetch devices")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process devices fetching")
            raise
        finally:
            if system is not None:
                pymtml.mtmlLibraryFreeSystem(system)

        return ret

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Fetch the usage of MThreads GPUs using pymtml, merged into the given
        devices in place.

        Args:
            devices:
                The devices to refresh, matched by UUID.
                If None, detects the devices' information first.

        Returns:
            The devices carrying usage,
            or None if not supported.

        Raises:
            If there is an error during detection.

        """
        if not self.is_supported():
            return None

        if devices is None:
            devices = self.detect_info()
            if devices is None:
                return None

        usages: Devices = []

        try:
            pymtml.mtmlLibraryInit()

            dev_count = pymtml.mtmlLibraryCountDevice()
            for dev_idx in range(dev_count):
                # MTML enumerates by index, so the whole set is read and
                # merge_devices_usage keeps what the caller asked for,
                # as the operator's MonitorAccelerator does.
                dev = pymtml.mtmlLibraryInitDeviceByIndex(dev_idx)
                try:
                    dev_uuid = pymtml.mtmlDeviceGetUUID(dev)
                    dev_power_used = pymtml.mtmlDeviceGetPowerUsage(dev)

                    with pymtml.mtmlMemoryContext(dev) as devmem:
                        dev_mem = byte_to_mebibyte(  # byte to MiB
                            pymtml.mtmlMemoryGetTotal(devmem),
                        )
                        dev_mem_used = byte_to_mebibyte(  # byte to MiB
                            pymtml.mtmlMemoryGetUsed(devmem),
                        )
                        dev_mem_status = _get_memory_status(devmem)

                    with pymtml.mtmlGpuContext(dev) as devgpu:
                        dev_cores_util = pymtml.mtmlGpuGetUtilization(devgpu)
                        dev_temp = pymtml.mtmlGpuGetTemperature(devgpu)
                finally:
                    pymtml.mtmlLibraryFreeDevice(dev)

                if dev_cores_util is None:
                    debug_log_warning(
                        logger,
                        "Failed to get device %d cores utilization, setting to 0",
                        dev_idx,
                    )
                    dev_cores_util = 0

                usages.append(
                    Device(
                        uuid=dev_uuid,
                        cores_utilization=dev_cores_util,
                        memory_used=dev_mem_used,
                        memory_utilization=get_utilization(dev_mem_used, dev_mem),
                        memory_status=dev_mem_status,
                        temperature=dev_temp,
                        power_used=dev_power_used,
                    ),
                )

        except pymtml.MTMLError:
            debug_log_exception(logger, "Failed to fetch devices usage")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process devices usage fetching")
            raise

        return merge_devices_usage(devices, usages)

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get the Topology object between MThreads GPUs.

        Args:
            devices:
                The list of detected MThreads devices.
                If None, detect topology for all available devices.

        Returns:
            The Topology object, or None if not supported.

        """
        if devices is None:
            devices = self.detect_info()
            if devices is None:
                return None

        devices_count = len(devices)
        ret = Topology(
            manufacturer=self.manufacturer,
            devices_count=devices_count,
        )

        handles: list[Any] = []
        bdfs: list[str] = []
        uuids: list[str] = []
        links_states: list[_MTLinkState | None] = []

        try:
            pymtml.mtmlLibraryInit()

            # Pass 1: gather handles, identity, affinities, and MTLink state.
            for i, dev_i in enumerate(devices):
                dev_i_handle = pymtml.mtmlLibraryInitDeviceByIndex(dev_i.index)
                handles.append(dev_i_handle)

                dev_i_appendix = dev_i.appendix or {}
                dev_i_bdf = _normalize_bdf(dev_i_appendix.get("bdf"))
                bdfs.append(dev_i_bdf)
                uuids.append(dev_i.uuid or "")

                # Get NUMA and CPU affinities.
                ret.devices_numa_affinities[i] = dev_i_appendix.get("numa", "")
                ret.devices_cpu_affinities[i] = map_numa_node_to_cpu_affinity(
                    ret.devices_numa_affinities[i],
                )

                # Record per-device identity.
                ret.appendices[i]["index"] = dev_i.index
                if dev_i_bdf:
                    ret.appendices[i]["bdf"] = dev_i_bdf
                if dev_i.uuid:
                    ret.appendices[i]["uuid"] = dev_i.uuid
                if dev_i.name:
                    ret.appendices[i]["name"] = dev_i.name

                # Get links state if applicable.
                dev_i_links_state = _get_links_state(dev_i_handle)
                if dev_i_links_state is not None:
                    ret.appendices[i].update(dev_i_links_state.to_appendix())
                links_states.append(dev_i_links_state)

            # Pass 2: resolve pairwise distances symmetrically using remote
            # MTLink endpoint / layout queries before falling back to PCIe.
            for i in range(devices_count):
                for j in range(i + 1, devices_count):
                    if bdfs[i] and bdfs[i] == bdfs[j]:
                        distance = TopologyDistanceEnum.SELF
                    else:
                        pair_links = _resolve_mtlink_pair(
                            links_states[i],
                            bdfs[i],
                            uuids[i],
                            handles[i],
                            links_states[j],
                            bdfs[j],
                            uuids[j],
                            handles[j],
                        )
                        if pair_links > 0:
                            distance = TopologyDistanceEnum.LINK
                            ret.appendices[i].setdefault("peer_link_counts", {})[
                                str(j)
                            ] = pair_links
                            ret.appendices[j].setdefault("peer_link_counts", {})[
                                str(i)
                            ] = pair_links
                        else:
                            distance = TopologyDistanceEnum.UNK
                            try:
                                topo = pymtml.mtmlDeviceGetTopologyLevel(
                                    handles[i],
                                    handles[j],
                                )
                                distance = _TOPOLOGY_DISTANCE_MAPPING.get(
                                    topo,
                                    distance,
                                )
                            except pymtml.MTMLError:
                                debug_log_warning(
                                    logger,
                                    "Failed to get distance between device %d and %d",
                                    devices[i].index,
                                    devices[j].index,
                                )

                    ret.devices_distances[i][j] = distance
                    ret.devices_distances[j][i] = distance

        except Exception:
            debug_log_exception(logger, "Failed to process topology fetching")
            raise
        finally:
            for handle in handles:
                with contextlib.suppress(pymtml.MTMLError):
                    pymtml.mtmlLibraryFreeDevice(handle)

        return ret


def _get_memory_status(
    devmem: pymtml.c_mtmlMemory_t,
) -> DeviceMemoryStatusEnum:
    """
    Get the memory status of a given device.

    Both the information and the usage query report it, mirroring the operator,
    which flags a card unhealthy from DetectAccelerator and MonitorAccelerator
    alike. The usage query cannot skip it: merging usage overwrites the status,
    so a status it did not read would erase the one the information query found.

    Args:
        devmem:
            The device memory handle.

    Returns:
        The memory status of the device.

    """
    if envs.GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK:
        return DeviceMemoryStatusEnum.HEALTHY

    with contextlib.suppress(pymtml.MTMLError):
        dev_mem_ecc_errors = pymtml.mtmlMemoryGetEccErrorCounter(
            devmem,
            pymtml.MTML_MEMORY_ERROR_TYPE_UNCORRECTED,
            pymtml.MTML_VOLATILE_ECC,
            pymtml.MTML_MEMORY_LOCATION_DRAM,
        )
        if dev_mem_ecc_errors > 0:
            return DeviceMemoryStatusEnum.UNHEALTHY

    return DeviceMemoryStatusEnum.HEALTHY


@dataclass
class _MTLinkState:
    """
    Per-GPU MTLink lane state and resolved remote endpoints.
    """

    links_count: int
    links_state: int
    links_active_count: int
    peer_bdfs: dict[str, int] = field(default_factory=dict)
    peer_uuids: dict[str, int] = field(default_factory=dict)
    fallback_active_count: int = 0

    def to_appendix(self) -> dict[str, Any]:
        return {
            "links_count": self.links_count,
            "links_state": self.links_state,
            "links_active_count": self.links_active_count,
            "degraded": self.links_count > 0
            and self.links_active_count < self.links_count,
        }


def _normalize_bdf(bdf: str | bytes | None) -> str:
    """
    Normalize a PCI BDF string to lowercase `dddd:bb:dd.f` form,
    returning empty string for `None` or invalid BDF tokens.
    """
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


def _extract_pci_bdf(pci_info: Any) -> str:
    """
    Extract and normalize a PCI BDF from an MTML PCI info structure.
    """
    segment = getattr(pci_info, "segment", None)
    bus = getattr(pci_info, "bus", None)
    device = getattr(pci_info, "device", None)
    if (
        isinstance(segment, int)
        and isinstance(bus, int)
        and isinstance(device, int)
        and segment >= 0
        and 0 <= bus <= 0xFF
        and 0 <= device <= 0x1F
    ):
        return f"{segment:04x}:{bus:02x}:{device:02x}.0"
    for attr in ("busId", "busIdLegacy"):
        normalized = _normalize_bdf(getattr(pci_info, attr, None))
        if normalized:
            return normalized
    return ""


def _get_links_state(
    dev: pymtml.c_mtmlDevice_t,
) -> _MTLinkState | None:
    """
    Get the MTLink links count, state, and remote endpoints for a device.

    Args:
        dev:
            The MTLink device handle.

    Returns:
        An `_MTLinkState` describing active lanes and remote peers,
        or None if MTLink is unsupported or no lane could be queried.

    """
    dev_links_count = 0
    try:
        dev_link_spec = pymtml.mtmlDeviceGetMtLinkSpec(dev)
        dev_links_count = dev_link_spec.linkNum
    except pymtml.MTMLError:
        debug_log_warning(logger, "Failed to get MTLink links count")
    if not dev_links_count:
        return None

    dev_links_count = int(dev_links_count)
    dev_links_state = 0
    dev_links_active_count = 0
    queried_count = 0
    peer_bdfs: dict[str, int] = {}
    peer_uuids: dict[str, int] = {}
    fallback_active_count = 0

    get_remote_dev = getattr(pymtml, "mtmlDeviceGetMtLinkRemoteDevice", None)
    get_pci_info = getattr(pymtml, "mtmlDeviceGetPciInfo", None)
    get_uuid = getattr(pymtml, "mtmlDeviceGetUUID", None)

    for link_idx in range(dev_links_count):
        try:
            dev_link_state = pymtml.mtmlDeviceGetMtLinkState(dev, link_idx)
        except pymtml.MTMLError:
            debug_log_warning(logger, "Failed to get MTLink link state")
            continue
        queried_count += 1
        if dev_link_state != pymtml.MTML_MTLINK_STATE_UP:
            continue

        dev_links_state |= 1 << link_idx
        dev_links_active_count += 1

        resolved = False
        if callable(get_remote_dev):
            try:
                remote_dev = get_remote_dev(dev, link_idx)
            except pymtml.MTMLError:
                remote_dev = None
            if remote_dev is not None:
                if callable(get_pci_info):
                    with contextlib.suppress(pymtml.MTMLError):
                        remote_bdf = _extract_pci_bdf(get_pci_info(remote_dev))
                        if remote_bdf:
                            peer_bdfs[remote_bdf] = peer_bdfs.get(remote_bdf, 0) + 1
                            resolved = True
                if callable(get_uuid):
                    with contextlib.suppress(pymtml.MTMLError):
                        remote_uuid = get_uuid(remote_dev)
                        if remote_uuid:
                            peer_uuids[remote_uuid] = peer_uuids.get(remote_uuid, 0) + 1
                            resolved = True
        if not resolved:
            fallback_active_count += 1

    if queried_count == 0:
        return None

    return _MTLinkState(
        links_count=dev_links_count,
        links_state=dev_links_state,
        links_active_count=dev_links_active_count,
        peer_bdfs=peer_bdfs,
        peer_uuids=peer_uuids,
        fallback_active_count=fallback_active_count,
    )


def _resolve_mtlink_pair(
    state_i: _MTLinkState | None,
    bdf_i: str,
    uuid_i: str,
    handle_i: Any,
    state_j: _MTLinkState | None,
    bdf_j: str,
    uuid_j: str,
    handle_j: Any,
) -> int:
    """
    Resolve active MTLink lane count between two distinct MThreads GPUs.

    Returns 0 if either GPU has no active MTLinks or if remote-device /
    layout queries show the pair is not connected over MTLink.
    """
    if (
        state_i is None
        or state_j is None
        or state_i.links_active_count <= 0
        or state_j.links_active_count <= 0
    ):
        return 0

    direct_ij = max(
        state_i.peer_bdfs.get(bdf_j, 0) if bdf_j else 0,
        state_i.peer_uuids.get(uuid_j, 0) if uuid_j else 0,
    )
    direct_ji = max(
        state_j.peer_bdfs.get(bdf_i, 0) if bdf_i else 0,
        state_j.peer_uuids.get(uuid_i, 0) if uuid_i else 0,
    )
    if direct_ij > 0 and direct_ji > 0:
        return min(direct_ij, direct_ji)
    if direct_ij > 0 and state_j.fallback_active_count > 0:
        return min(direct_ij, state_j.fallback_active_count)
    if direct_ji > 0 and state_i.fallback_active_count > 0:
        return min(direct_ji, state_i.fallback_active_count)

    # When both endpoints resolved all active lanes via remote-device queries
    # and neither points to the other, they do not share a direct MTLink.
    if state_i.fallback_active_count == 0 and state_j.fallback_active_count == 0:
        return 0

    count_layouts = getattr(pymtml, "mtmlDeviceCountMtLinkLayouts", None)
    if callable(count_layouts):
        try:
            layouts = int(count_layouts(handle_i, handle_j))
        except pymtml.MTMLError:
            layouts = None
        if layouts is not None:
            if layouts > 0:
                return min(
                    layouts,
                    state_i.links_active_count,
                    state_j.links_active_count,
                )
            return 0

    if state_i.fallback_active_count > 0 and state_j.fallback_active_count > 0:
        return min(state_i.fallback_active_count, state_j.fallback_active_count)

    return 0
