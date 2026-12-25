from __future__ import annotations as __future_annotations__

import contextlib
import logging
import math
import threading
import time
from dataclasses import dataclass, field
from functools import lru_cache
from typing import TYPE_CHECKING, Any

from .. import envs
from ..logging import debug_log_exception, debug_log_warning
from . import pyhgml
from .__types__ import (
    Detector,
    Device,
    DeviceMemoryStatusEnum,
    Devices,
    ManufacturerEnum,
    Topology,
    TopologyDistanceEnum,
    index_mig_devices,
    merge_devices_usage,
)
from .__utils__ import (
    PCIDevice,
    bitmask_to_str,
    byte_to_mebibyte,
    get_brief_version,
    get_numa_node_by_bdf,
    get_numa_nodeset_size,
    get_pci_devices,
    get_utilization,
    map_numa_node_to_cpu_affinity,
)

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)


class THeadDetector(Detector):
    """
    Detect T-Head PPUs.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check if the T-Head detector is supported.

        Returns:
            True if supported, False otherwise.

        """
        supported = False
        if envs.GPUSTACK_RUNTIME_DETECT.lower() not in ("auto", "thead"):
            logger.debug("T-Head detection is disabled by environment variable")
            return supported

        pci_devs = THeadDetector.detect_pci_devices()
        if not pci_devs and not envs.GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK:
            logger.debug("No T-Head PCI devices found")
            return supported

        try:
            pyhgml.hgmlInit()
            supported = True
        except Exception:
            debug_log_exception(logger, "Failed to initialize HGML")

        return supported

    @staticmethod
    @lru_cache(maxsize=1)
    def detect_pci_devices() -> dict[str, PCIDevice]:
        # See https://pcisig.com/membership/member-companies?combine=Alibaba.
        pci_devs = get_pci_devices(vendor="0x1ded")
        if not pci_devs:
            return {}
        return {dev.address: dev for dev in pci_devs}

    def __init__(self):
        super().__init__(ManufacturerEnum.THEAD)

    def detect_info(self) -> Devices | None:
        """
        Detect T-Head GPUs' inventory using pyhgml, without usage metrics.

        Returns:
            A list of detected T-Head GPU devices,
            or None if not supported.

        Raises:
            If there is an error during detection.

        """
        if not self.is_supported():
            return None

        ret: Devices = []

        try:
            pyhgml.hgmlInit()

            sys_driver_ver = pyhgml.hgmlSystemGetDriverVersion()

            sys_runtime_ver_original = None
            sys_runtime_ver = None
            with contextlib.suppress(pyhgml.HGMLError):
                sys_runtime_ver_original = pyhgml.hgmlSystemGetHggcDriverVersion()
                sys_runtime_ver_original = ".".join(
                    map(
                        str,
                        [
                            sys_runtime_ver_original // 1000,
                            (sys_runtime_ver_original % 1000) // 10,
                            (sys_runtime_ver_original % 10),
                        ],
                    ),
                )
                sys_runtime_ver = get_brief_version(
                    sys_runtime_ver_original,
                )

            # MIG devices of every MIG-enabled card, keyed by the card's
            # enumeration index, and the largest number of MIG devices a card
            # can host: both are needed to number them once every card is
            # detected, see index_mig_devices.
            devs_mig_devices: dict[int, list[dict]] = {}
            devs_mig_slots = 0

            dev_count = pyhgml.hgmlDeviceGetCount()
            for dev_idx in range(dev_count):
                dev = pyhgml.hgmlDeviceGetHandleByIndex(dev_idx)

                dev_cc_t = pyhgml.hgmlDeviceGetHggcComputeCapability(dev)
                dev_cc = ".".join(map(str, dev_cc_t))

                dev_pci_info = pyhgml.hgmlDeviceGetPciInfo(dev)
                dev_bdf = str(dev_pci_info.busIdLegacy).lower()

                dev_numa = get_numa_node_by_bdf(dev_bdf)
                if not dev_numa:
                    with contextlib.suppress(pyhgml.HGMLError):
                        dev_node_affinity = pyhgml.hgmlDeviceGetMemoryAffinity(
                            dev,
                            get_numa_nodeset_size(),
                            pyhgml.HGML_AFFINITY_SCOPE_NODE,
                        )
                        dev_numa = bitmask_to_str(list(dev_node_affinity))

                # The power limit is inventory; the power actually drawn is
                # usage, and belongs to detect_usage.
                dev_power = None
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_power = pyhgml.hgmlDeviceGetPowerManagementDefaultLimit(dev)
                    dev_power = dev_power // 1000  # mW to W

                dev_mig_mode = pyhgml.HGML_DEVICE_MIG_DISABLE
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_mig_mode, _ = pyhgml.hgmlDeviceGetMigMode(dev)

                dev_index = dev_idx

                # Device.index is the enumeration index, while the driver's
                # minor number goes to the appendix. Unlike NVIDIA's and
                # Iluvatar's, the T-Head device node is named after the card
                # ordinal and not after this number: the operator records it
                # purely to PROVE a node addresses the card it describes, so it
                # is left absent when the driver cannot answer rather than
                # substituted by the enumeration index -- a substituted value
                # would make a wrong ordinal look proven.
                dev_minor_number = None
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_minor_number = pyhgml.hgmlDeviceGetMinorNumber(dev)

                # Report the physical card, whether or not MIG is enabled.
                # MIG instances are partitioned on demand by the operator's
                # device-manager; they are not separate allocatable devices
                # in this inventory. A MIG-enabled card is marked ``mig``
                # in the appendix instead.

                dev_name = pyhgml.hgmlDeviceGetName(dev)

                dev_uuid = pyhgml.hgmlDeviceGetUUID(dev)

                dev_cores = None
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_cores = pyhgml.hgmlDeviceGetNumGpuCores(dev)

                dev_mem, _ = _get_memory_info(dev)
                dev_mem_status = _get_memory_status(
                    dev,
                    pyhgml.HGML_VOLATILE_ECC,
                    pyhgml.HGML_MEMORY_LOCATION_DRAM,
                )

                dev_appendix = {
                    "mig": dev_mig_mode != pyhgml.HGML_DEVICE_MIG_DISABLE,
                    "bdf": dev_bdf,
                }
                if dev_minor_number is not None:
                    dev_appendix["minor_number"] = dev_minor_number
                if dev_mig_mode != pyhgml.HGML_DEVICE_MIG_DISABLE:
                    dev_mig_slots = 0
                    with contextlib.suppress(pyhgml.HGMLError):
                        dev_mig_slots = pyhgml.hgmlDeviceGetMaxMigDeviceCount(dev)
                    devs_mig_slots = max(devs_mig_slots, dev_mig_slots)
                    dev_mig_devices = _get_mig_devices(
                        dev,
                        dev_mig_slots,
                        sys_driver_ver,
                        sys_runtime_ver,
                        sys_runtime_ver_original,
                        dev_cc,
                        dev_power,
                        dev_bdf,
                        dev_numa,
                        dev_uuid,
                    )
                    dev_appendix["mig_devices"] = dev_mig_devices
                    devs_mig_devices[dev_idx] = dev_mig_devices
                if dev_numa:
                    dev_appendix["numa"] = dev_numa

                ret.append(
                    Device(
                        manufacturer=self.manufacturer,
                        index=dev_index,
                        name=dev_name,
                        uuid=dev_uuid,
                        driver_version=sys_driver_ver,
                        runtime_version=sys_runtime_ver,
                        runtime_version_original=sys_runtime_ver_original,
                        compute_capability=dev_cc,
                        cores=dev_cores,
                        memory=dev_mem,
                        memory_status=dev_mem_status,
                        power=dev_power,
                        appendix=dev_appendix,
                    ),
                )

            index_mig_devices(ret, devs_mig_devices, devs_mig_slots)
        except pyhgml.HGMLError:
            debug_log_exception(logger, "Failed to fetch devices")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process devices fetching")
            raise

        return ret

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Fetch T-Head GPUs' usage using pyhgml, merged into the given devices.

        Args:
            devices:
                The devices to refresh, matched by UUID, GPU/compute instance
                entries in ``appendix["mig_devices"]`` included.
                If None, detects the devices' information first.

        Returns:
            The devices carrying usage,
            or None if not supported.

        Raises:
            If there is an error during fetching.

        """
        if not self.is_supported():
            return None

        if devices is None:
            devices = self.detect_info()
        if not devices:
            _reset_gpm_samples()
            return devices

        # The usage query enumerates the driver's devices on its own and returns
        # them keyed by UUID, mirroring the operator's MonitorAccelerator: a
        # metrics list is joined by device identity, never by index, as an index
        # is not stable across a re-detection.
        usages: Devices = []
        mig_targets: list[_MigUsageTarget] = []

        try:
            pyhgml.hgmlInit()

            dev_count = pyhgml.hgmlDeviceGetCount()
            for dev_idx in range(dev_count):
                dev = pyhgml.hgmlDeviceGetHandleByIndex(dev_idx)

                dev_uuid = pyhgml.hgmlDeviceGetUUID(dev)

                dev_cores_util = None
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_util_rates = pyhgml.hgmlDeviceGetUtilizationRates(dev)
                    dev_cores_util = dev_util_rates.gpu
                if dev_cores_util is None:
                    debug_log_warning(
                        logger,
                        "Failed to get device %d cores utilization, setting to 0",
                        dev_idx,
                    )
                    dev_cores_util = 0

                dev_mem, dev_mem_used = _get_memory_info(dev)
                dev_mem_status = _get_memory_status(
                    dev,
                    pyhgml.HGML_VOLATILE_ECC,
                    pyhgml.HGML_MEMORY_LOCATION_DRAM,
                )

                dev_temp = None
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_temp = pyhgml.hgmlDeviceGetTemperature(
                        dev,
                        pyhgml.HGML_TEMPERATURE_GPU,
                    )

                dev_power_used = None
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_power_used = (
                        pyhgml.hgmlDeviceGetPowerUsage(dev) // 1000
                    )  # mW to W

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

                dev_mig_mode = pyhgml.HGML_DEVICE_MIG_DISABLE
                with contextlib.suppress(pyhgml.HGMLError):
                    dev_mig_mode, _ = pyhgml.hgmlDeviceGetMigMode(dev)
                if dev_mig_mode != pyhgml.HGML_DEVICE_MIG_DISABLE:
                    dev_mig_slots = 0
                    with contextlib.suppress(pyhgml.HGMLError):
                        dev_mig_slots = pyhgml.hgmlDeviceGetMaxMigDeviceCount(dev)
                    mig_targets.extend(
                        _collect_mig_usage_targets(
                            dev,
                            dev_uuid,
                            dev_mig_slots,
                            dev_temp,
                            dev_power_used,
                        ),
                    )

            mig_utils = _sample_mig_gpm_utils(mig_targets)
            for target in mig_targets:
                target.usage.cores_utilization = mig_utils.get(target.key)
                usages.append(target.usage)
        except pyhgml.HGMLError:
            debug_log_exception(logger, "Failed to fetch devices usage")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process devices usage fetching")
            raise

        return merge_devices_usage(devices, usages)

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get the Topology object between T-Head PPUs.

        Args:
            devices:
                The list of detected T-Head devices.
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

        get_links_cache: dict[str, _ICNLinkState | None] = {}
        handles: list[Any] = []
        bdfs: list[str] = []
        links_states: list[_ICNLinkState | None] = []

        try:
            pyhgml.hgmlInit()

            # Pass 1: gather handles, identity, affinities, and ICNLink state.
            for i, dev_i in enumerate(devices):
                dev_i_appendix = dev_i.appendix or {}
                dev_i_bdf = _normalize_bdf(dev_i_appendix.get("bdf"))
                dev_i_sliced = bool(dev_i_appendix.get("sliced", False))
                parent_uuid = dev_i_appendix.get("parent_uuid")
                if dev_i_sliced:
                    if dev_i_bdf:
                        dev_i_handle = pyhgml.hgmlDeviceGetHandleByPciBusId(dev_i_bdf)
                    elif parent_uuid:
                        dev_i_handle = pyhgml.hgmlDeviceGetHandleByUUID(parent_uuid)
                    else:
                        dev_i_handle = pyhgml.hgmlDeviceGetHandleByUUID(dev_i.uuid)
                else:
                    dev_i_handle = pyhgml.hgmlDeviceGetHandleByUUID(dev_i.uuid)

                if not dev_i_bdf:
                    get_pci_info = getattr(pyhgml, "hgmlDeviceGetPciInfo", None)
                    if callable(get_pci_info):
                        with contextlib.suppress(pyhgml.HGMLError):
                            dev_i_bdf = _extract_pci_bdf(get_pci_info(dev_i_handle))

                if dev_i_sliced and not parent_uuid:
                    with contextlib.suppress(pyhgml.HGMLError):
                        parent_uuid = pyhgml.hgmlDeviceGetUUID(dev_i_handle)

                # Get NUMA and CPU affinities.
                ret.devices_numa_affinities[i] = dev_i_appendix.get("numa", "")
                ret.devices_cpu_affinities[i] = map_numa_node_to_cpu_affinity(
                    ret.devices_numa_affinities[i],
                )

                # Record per-device physical identity.
                ret.appendices[i]["index"] = dev_i.index
                if dev_i_bdf:
                    ret.appendices[i]["bdf"] = dev_i_bdf
                if dev_i.uuid:
                    ret.appendices[i]["uuid"] = dev_i.uuid
                if dev_i.name:
                    ret.appendices[i]["name"] = dev_i.name
                if dev_i_sliced and parent_uuid:
                    ret.appendices[i]["parent_uuid"] = parent_uuid

                # Get links state if applicable, cached per physical BDF.
                if dev_i_bdf and dev_i_bdf in get_links_cache:
                    dev_i_links_state = get_links_cache[dev_i_bdf]
                else:
                    dev_i_links_state = _get_links_state(dev_i_handle)
                    if dev_i_bdf:
                        get_links_cache[dev_i_bdf] = dev_i_links_state

                if dev_i_links_state is not None:
                    ret.appendices[i].update(dev_i_links_state.to_appendix())

                handles.append(dev_i_handle)
                bdfs.append(dev_i_bdf)
                links_states.append(dev_i_links_state)

            all_device_bdfs = {bdf for bdf in bdfs if bdf}

            # Pass 2: resolve pairwise distances symmetrically using real
            # remote ICNLink endpoints before falling back to PCIe.
            for i in range(devices_count):
                for j in range(i + 1, devices_count):
                    if bdfs[i] and bdfs[i] == bdfs[j]:
                        distance = TopologyDistanceEnum.SELF
                    else:
                        pair_links = _resolve_icnlink_pair(
                            links_states[i],
                            bdfs[i],
                            links_states[j],
                            bdfs[j],
                            all_device_bdfs,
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
                                distance = pyhgml.hgmlDeviceGetTopologyCommonAncestor(
                                    handles[i],
                                    handles[j],
                                )
                            except pyhgml.HGMLError:
                                debug_log_exception(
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

        return ret


def _get_memory_info(
    dev: pyhgml.c_hgmlDevice_t,
) -> tuple[int, int]:
    """
    Get a device's total and used memory.

    Args:
        dev:
            The HGML device handle.

    Returns:
        The total and used memory in MiB, both 0 if unreadable.

    """
    with contextlib.suppress(pyhgml.HGMLError):
        dev_mem_info = pyhgml.hgmlDeviceGetMemoryInfo(dev)
        return (
            byte_to_mebibyte(dev_mem_info.total),
            byte_to_mebibyte(dev_mem_info.used),
        )

    return 0, 0


def _get_memory_status(
    dev: pyhgml.c_hgmlDevice_t,
    ecc_counter_type: int,
    memory_location: int,
) -> DeviceMemoryStatusEnum:
    """
    Get a device's memory health from its uncorrected ECC error counter.

    Both queries produce it, mirroring the operator, which reports `Unhealthy`
    from `DetectAccelerator` and `MonitorAccelerator` alike. The usage query
    cannot skip it: merging usage overwrites the status, so a status it did not
    read would erase the one the information query found.

    A failed read yields no verdict, as the operator's counter read does: only
    a readable value may condemn a card. The M-device aggregate-ECC probe
    keeps its own verdict, for it reads a value rather than an error.

    Args:
        dev:
            The HGML device handle.
        ecc_counter_type:
            The ECC counter type to read, volatile or aggregate.
        memory_location:
            The memory location to read the counter of.

    Returns:
        The memory status.

    """
    if envs.GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK:
        return DeviceMemoryStatusEnum.HEALTHY

    try:
        dev_mem_ecc_errors = pyhgml.hgmlDeviceGetMemoryErrorCounter(
            dev,
            pyhgml.HGML_MEMORY_ERROR_TYPE_UNCORRECTED,
            ecc_counter_type,
            memory_location,
        )
        if dev_mem_ecc_errors > 0:
            return DeviceMemoryStatusEnum.UNHEALTHY
    except pyhgml.HGMLError:
        # Fail open: a query the driver errors on yields no verdict, so the
        # card stays unjudged.
        debug_log_warning(logger, "Failed to read the ECC error counter")

    return DeviceMemoryStatusEnum.HEALTHY


_monotonic = time.monotonic
"""
The clock GPM sample age is measured on. Module-level indirection so tests can
drive sample intervals deterministically.
"""

_GPM_SAMPLE_MIN_INTERVAL = 0.15
"""
Minimum interval in seconds between two GPM samples.
"""

_GPM_SAMPLE_MAX_INTERVAL = 300.0
"""
Maximum age in seconds for a cached GPM sample before re-bootstrapping,
avoiding stale or wrapped counter deltas across long idle gaps.
"""

_GPM_SAMPLE_COLD_WAIT = 0.15
"""
Single batched wait in seconds used to bootstrap cold or expired GPM targets.
"""


@dataclass
class _GpmSampleEntry:
    """
    A retained GPM sample buffer and the monotonic timestamp it was captured at.
    """

    sample: pyhgml.c_hgmlGpmSample_t
    captured_at: float
    free_fn: Callable[[pyhgml.c_hgmlGpmSample_t], None]
    error_type: type[Exception]

    def free(self) -> None:
        if self.sample:
            with contextlib.suppress(self.error_type):
                self.free_fn(self.sample)
            self.sample = None


@dataclass
class _MigUsageTarget:
    """
    A MIG instance gathered during a usage pass, paired with its GPM sampling
    identity so all MIG instances across cards can be sampled in one batch.
    """

    key: tuple[str, str, int]
    dev: pyhgml.c_hgmlDevice_t
    gpu_instance_id: int
    gpm_supported: bool
    usage: Device


_gpm_samples_lock = threading.Lock()
_gpm_samples: dict[tuple[str, str, int], _GpmSampleEntry] = {}


def _reset_gpm_samples() -> None:
    """
    Free and drop all retained GPM samples. Used on shutdown and by tests.
    """
    with _gpm_samples_lock:
        entries = list(_gpm_samples.values())
        _gpm_samples.clear()
    for entry in entries:
        entry.free()


pyhgml.register_shutdown_hook(_reset_gpm_samples)


def _free_gpm_sample(sample: pyhgml.c_hgmlGpmSample_t | None) -> None:
    """
    Free a GPM sample without letting a driver error abort or leak siblings.
    """
    if sample:
        with contextlib.suppress(pyhgml.HGMLError):
            pyhgml.hgmlGpmSampleFree(sample)


def _is_gpm_supported(dev: pyhgml.c_hgmlDevice_t) -> bool:
    """
    Return whether the physical card supports HGML GPM queries.
    """
    try:
        dev_gpm_support = pyhgml.hgmlGpmQueryDeviceSupport(dev)
        return bool(dev_gpm_support.isSupportedDevice)
    except pyhgml.HGMLError:
        debug_log_warning(logger, "Unsupported GPM query")
        return False


def _clamp_gpm_percent(value: float) -> int | None:
    """
    Convert a finite GPM percentage into an integer clamped to [0, 100].
    """
    if not math.isfinite(value):
        return None
    return round(max(0.0, min(100.0, value)))


def _compute_mig_gpm_util(
    sample1: pyhgml.c_hgmlGpmSample_t,
    sample2: pyhgml.c_hgmlGpmSample_t,
) -> int | None:
    """
    Compute MIG instance utilization from two GPM samples using
    ``HGML_GPM_METRIC_SM_UTIL``.
    """
    metrics = [pyhgml.HGML_GPM_METRIC_SM_UTIL]
    dev_gpm_metrics = pyhgml.c_hgmlGpmMetricsGet_t()
    dev_gpm_metrics.version = pyhgml.HGML_GPM_METRICS_GET_VERSION
    dev_gpm_metrics.numMetrics = len(metrics)
    dev_gpm_metrics.sample1 = sample1
    dev_gpm_metrics.sample2 = sample2
    dev_gpm_metrics.metrics[0].metricId = metrics[0]
    try:
        pyhgml.hgmlGpmMetricsGet(dev_gpm_metrics)
    except pyhgml.HGMLError:
        debug_log_exception(logger, "Failed to get GPM metrics")
        return None

    metric = dev_gpm_metrics.metrics[0]
    if metric.hgmlReturn == pyhgml.HGML_SUCCESS:
        return _clamp_gpm_percent(metric.value)

    return None


def _capture_mig_gpm_sample(
    dev: pyhgml.c_hgmlDevice_t,
    gpu_instance_id: int,
) -> tuple[pyhgml.c_hgmlGpmSample_t, float] | None:
    """
    Allocate and capture one GPM sample for a MIG GPU instance.
    """
    sample = None
    try:
        sample = pyhgml.hgmlGpmSampleAlloc()
        pyhgml.hgmlGpmMigSampleGet(dev, gpu_instance_id, sample)
        return sample, _monotonic()
    except pyhgml.HGMLError:
        debug_log_exception(logger, "Failed to get GPM sample")
        _free_gpm_sample(sample)
        return None


def _store_gpm_sample(
    key: tuple[str, str, int],
    sample: pyhgml.c_hgmlGpmSample_t,
    captured_at: float,
) -> None:
    """
    Retain the newest GPM sample for ``key`` and free any superseded buffer.
    """
    entry = _GpmSampleEntry(
        sample=sample,
        captured_at=captured_at,
        free_fn=pyhgml.hgmlGpmSampleFree,
        error_type=pyhgml.HGMLError,
    )
    stale: _GpmSampleEntry | None = None
    with _gpm_samples_lock:
        existing = _gpm_samples.get(key)
        if existing is not None and existing.captured_at > captured_at:
            stale = entry
        else:
            stale = existing
            _gpm_samples[key] = entry
    if stale is not None:
        stale.free()


def _sample_mig_gpm_utils(
    targets: list[_MigUsageTarget],
) -> dict[tuple[str, str, int], int | None]:
    """
    Sample GPU utilization for all MIG targets in one pass.

    Steady-state polls compute continuous deltas against the previous pass's
    cached sample with zero sleep. Cold or expired targets share a single
    batched sleep outside the lock. Rapid polls below the minimum interval take
    an isolated sample pair without mutating cached entries.
    """
    active_keys = {target.key for target in targets if target.gpm_supported}
    to_free: list[_GpmSampleEntry] = []
    steady: list[tuple[_MigUsageTarget, _GpmSampleEntry]] = []
    cold: list[_MigUsageTarget] = []
    isolated: list[_MigUsageTarget] = []

    with _gpm_samples_lock:
        now = _monotonic()
        for key in list(_gpm_samples):
            if key not in active_keys:
                to_free.append(_gpm_samples.pop(key))

        for target in targets:
            if not target.gpm_supported:
                continue
            prev = _gpm_samples.get(target.key)
            if prev is None:
                cold.append(target)
                continue
            elapsed = now - prev.captured_at
            if _GPM_SAMPLE_MIN_INTERVAL <= elapsed <= _GPM_SAMPLE_MAX_INTERVAL:
                steady.append((target, _gpm_samples.pop(target.key)))
            elif elapsed < _GPM_SAMPLE_MIN_INTERVAL:
                isolated.append(target)
            else:
                to_free.append(_gpm_samples.pop(target.key))
                cold.append(target)

    for entry in to_free:
        entry.free()

    ret: dict[tuple[str, str, int], int | None] = {}

    try:
        for target, prev in steady:
            captured = _capture_mig_gpm_sample(target.dev, target.gpu_instance_id)
            if captured is None:
                prev.free()
                ret[target.key] = None
                continue
            sample2, ts2 = captured
            try:
                ret[target.key] = _compute_mig_gpm_util(prev.sample, sample2)
            except BaseException:
                _free_gpm_sample(sample2)
                raise
            prev.free()
            _store_gpm_sample(target.key, sample2, ts2)
    finally:
        for _, prev in steady:
            prev.free()

    batched: list[list] = []
    try:
        for target, retain in [
            *((t, True) for t in cold),
            *((t, False) for t in isolated),
        ]:
            captured = _capture_mig_gpm_sample(target.dev, target.gpu_instance_id)
            if captured is None:
                ret[target.key] = None
                continue
            batched.append([target, retain, captured[0]])

        if batched:
            time.sleep(_GPM_SAMPLE_COLD_WAIT)
            for item in batched:
                target, retain, sample1 = item
                captured = _capture_mig_gpm_sample(target.dev, target.gpu_instance_id)
                if captured is None:
                    _free_gpm_sample(sample1)
                    item[2] = None
                    ret[target.key] = None
                    continue
                sample2, ts2 = captured
                try:
                    ret[target.key] = _compute_mig_gpm_util(sample1, sample2)
                except BaseException:
                    _free_gpm_sample(sample2)
                    raise
                _free_gpm_sample(sample1)
                item[2] = None
                if retain:
                    _store_gpm_sample(target.key, sample2, ts2)
                else:
                    _free_gpm_sample(sample2)
    finally:
        for item in batched:
            _free_gpm_sample(item[2])

    return ret


def _extract_field_value(
    field_value: pyhgml.c_hgmlFieldValue_t,
) -> int | float | None:
    """
    Extract the value from a HGML field value structure.

    Args:
        field_value:
            The HGML field value structure.

    Returns:
        The extracted value as int, float, or None if unknown.

    """
    if field_value.hgmlReturn != pyhgml.HGML_SUCCESS:
        return None
    match field_value.valueType:
        case pyhgml.HGML_VALUE_TYPE_DOUBLE:
            return field_value.value.dVal
        case pyhgml.HGML_VALUE_TYPE_UNSIGNED_INT:
            return field_value.value.uiVal
        case pyhgml.HGML_VALUE_TYPE_UNSIGNED_LONG:
            return field_value.value.ulVal
        case pyhgml.HGML_VALUE_TYPE_UNSIGNED_LONG_LONG:
            return field_value.value.ullVal
        case pyhgml.HGML_VALUE_TYPE_SIGNED_LONG_LONG:
            return field_value.value.sllVal
        case pyhgml.HGML_VALUE_TYPE_SIGNED_INT:
            return field_value.value.siVal
    return None


@dataclass
class _ICNLinkState:
    """
    Per-PPU ICNLink lane state and resolved remote endpoints.
    """

    links_count: int
    links_state: int
    links_active_count: int
    switch_active_count: int = 0
    peer_bdfs: dict[str, int] = field(default_factory=dict)
    unknown_remote_bdfs: dict[str, int] = field(default_factory=dict)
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
    Extract and normalize a PCI BDF from an HGML PCI info structure,
    preferring the 32-byte `busId` over the 16-byte `busIdLegacy`.
    """
    for attr in ("busId", "busIdLegacy"):
        value = getattr(pci_info, attr, None)
        normalized = _normalize_bdf(value)
        if normalized:
            return normalized
    domain = getattr(pci_info, "domain", None)
    bus = getattr(pci_info, "bus", None)
    device = getattr(pci_info, "device", None)
    if (
        isinstance(domain, int)
        and isinstance(bus, int)
        and isinstance(device, int)
        and domain >= 0
        and 0 <= bus <= 0xFF
        and 0 <= device <= 0x1F
    ):
        return f"{domain:04x}:{bus:02x}:{device:02x}.0"
    return ""


def _get_icnlink_remote_bdf(dev: pyhgml.c_hgmlDevice_t, link_idx: int) -> str:
    get_remote_pci = getattr(pyhgml, "hgmlDeviceGetIcnLinkRemotePciInfo", None)
    if not callable(get_remote_pci):
        return ""
    try:
        return _extract_pci_bdf(get_remote_pci(dev, link_idx))
    except pyhgml.HGMLError:
        return ""


def _get_links_state(
    dev: pyhgml.c_hgmlDevice_t,
) -> _ICNLinkState | None:
    """
    Get the ICNLink links count, state, and remote endpoint classification
    for a device.

    Args:
        dev:
            The HGML device handle.

    Returns:
        An `_ICNLinkState` describing active lanes and remote endpoints,
        or None if ICNLink is unsupported or no lane could be queried.

    """
    dev_links_count = 0
    try:
        dev_fields = pyhgml.hgmlDeviceGetFieldValues(
            dev,
            fieldIds=[pyhgml.HGML_FI_DEV_ICNLINK_LINK_COUNT],
        )
        dev_links_count = _extract_field_value(dev_fields[0])
    except pyhgml.HGMLError:
        debug_log_warning(logger, "Failed to get ICNLink links count")
    if not dev_links_count:
        return None

    dev_links_count = int(dev_links_count)
    dev_links_state = 0
    dev_links_active_count = 0
    queried_count = 0
    switch_active_count = 0
    peer_bdfs: dict[str, int] = {}
    unknown_remote_bdfs: dict[str, int] = {}
    fallback_active_count = 0

    get_remote_type = getattr(pyhgml, "hgmlDeviceGetIcnLinkRemoteDeviceType", None)
    type_switch = getattr(pyhgml, "HGML_ICNLINK_DEVICE_TYPE_SWITCH", 2)
    type_ppu = getattr(pyhgml, "HGML_ICNLINK_DEVICE_TYPE_PPU", 0)

    for link_idx in range(dev_links_count):
        try:
            dev_link_state = pyhgml.hgmlDeviceGetIcnLinkState(dev, link_idx)
        except pyhgml.HGMLError:
            debug_log_warning(logger, "Failed to get ICNLink link state")
            continue
        queried_count += 1
        if not dev_link_state:
            continue

        dev_links_state |= 1 << link_idx
        dev_links_active_count += 1

        remote_type = None
        if callable(get_remote_type):
            with contextlib.suppress(pyhgml.HGMLError):
                remote_type = get_remote_type(dev, link_idx)

        if remote_type == type_switch:
            switch_active_count += 1
        elif remote_type == type_ppu:
            remote_bdf = _get_icnlink_remote_bdf(dev, link_idx)
            if remote_bdf:
                peer_bdfs[remote_bdf] = peer_bdfs.get(remote_bdf, 0) + 1
            else:
                fallback_active_count += 1
        else:
            remote_bdf = _get_icnlink_remote_bdf(dev, link_idx)
            if remote_bdf:
                unknown_remote_bdfs[remote_bdf] = (
                    unknown_remote_bdfs.get(remote_bdf, 0) + 1
                )
            else:
                fallback_active_count += 1

    if queried_count == 0:
        return None

    return _ICNLinkState(
        links_count=dev_links_count,
        links_state=dev_links_state,
        links_active_count=dev_links_active_count,
        switch_active_count=switch_active_count,
        peer_bdfs=peer_bdfs,
        unknown_remote_bdfs=unknown_remote_bdfs,
        fallback_active_count=fallback_active_count,
    )


def _resolve_icnlink_pair(
    state_i: _ICNLinkState | None,
    bdf_i: str,
    state_j: _ICNLinkState | None,
    bdf_j: str,
    all_device_bdfs: set[str],
) -> int:
    """
    Resolve the active ICNLink lane count between two distinct physical PPUs.

    Returns 0 if either PPU has no active ICNLinks or if no switch/direct-peer
    ICNLink path connects the pair.
    """
    if (
        state_i is None
        or state_j is None
        or state_i.links_active_count <= 0
        or state_j.links_active_count <= 0
    ):
        return 0

    direct_ij = (
        state_i.peer_bdfs.get(bdf_j, 0) + state_i.unknown_remote_bdfs.get(bdf_j, 0)
        if bdf_j
        else 0
    )
    direct_ji = (
        state_j.peer_bdfs.get(bdf_i, 0) + state_j.unknown_remote_bdfs.get(bdf_i, 0)
        if bdf_i
        else 0
    )
    if direct_ij > 0 and direct_ji > 0:
        return min(direct_ij, direct_ji)
    if direct_ij > 0 and state_j.fallback_active_count > 0:
        return min(direct_ij, state_j.fallback_active_count)
    if direct_ji > 0 and state_i.fallback_active_count > 0:
        return min(direct_ji, state_i.fallback_active_count)

    if state_i.switch_active_count > 0 and state_j.switch_active_count > 0:
        return min(state_i.switch_active_count, state_j.switch_active_count)

    unresolved_i = state_i.fallback_active_count + sum(
        cnt
        for bdf, cnt in state_i.unknown_remote_bdfs.items()
        if bdf not in all_device_bdfs
    )
    unresolved_j = state_j.fallback_active_count + sum(
        cnt
        for bdf, cnt in state_j.unknown_remote_bdfs.items()
        if bdf not in all_device_bdfs
    )
    if unresolved_i > 0 and unresolved_j > 0:
        return min(unresolved_i, unresolved_j)

    return 0


def _get_mig_devices(
    dev,
    dev_mig_slots: int,
    sys_driver_ver,
    sys_runtime_ver,
    sys_runtime_ver_original,
    dev_cc,
    dev_power,
    dev_bdf: str,
    dev_numa,
    dev_uuid: str = "",
) -> list[dict]:
    """
    Enumerate the card's current MIG devices with the same inventory detail a
    plain device carries (profile name, uuid, cores, total memory and memory
    health), returned as appendix entries of the physical card rather than
    standalone devices. Empty when MIG is enabled but no GPU instances exist
    yet. The operator has no T-Head equivalent of this enumeration; keeping it
    is a deliberate divergence.

    An entry keeps a Device's shape, so the fields the usage query owns are
    present at a Device's defaults: `_get_mig_usages` fills them.

    Each entry's `index` is the driver slot the MIG device was found at:
    index_mig_devices turns it into the device index once every card is
    detected.
    """
    ret: list[dict] = []
    for mdev_idx in range(dev_mig_slots):
        # Suppressed per instance, not per card: one instance refusing a read
        # used to abort the loop, so every later instance vanished from the
        # inventory. An empty slot raises here as well, which is how it is
        # skipped.
        with contextlib.suppress(pyhgml.HGMLError):
            mdev = pyhgml.hgmlDeviceGetMigDeviceHandleByIndex(dev, mdev_idx)
            if not mdev:
                continue

            mdev_uuid = pyhgml.hgmlDeviceGetUUID(mdev)

            mdev_mem, _ = _get_memory_info(mdev)
            mdev_mem_status = _get_memory_status(
                mdev,
                pyhgml.HGML_AGGREGATE_ECC,
                pyhgml.HGML_MEMORY_LOCATION_SRAM,
            )

            mdev_appendix = {
                "sliced": True,
                "mig": True,
                "bdf": dev_bdf,
            }
            if dev_uuid:
                mdev_appendix["parent_uuid"] = dev_uuid
            if dev_numa:
                mdev_appendix["numa"] = dev_numa

            mdev_gi_id = pyhgml.hgmlDeviceGetGpuInstanceId(mdev)
            mdev_appendix["gpu_instance_id"] = mdev_gi_id
            mdev_ci_id = pyhgml.hgmlDeviceGetComputeInstanceId(mdev)
            mdev_appendix["compute_instance_id"] = mdev_ci_id

            mdev_name = ""
            mdev_cores = None
            mdev_gi = pyhgml.hgmlDeviceGetGpuInstanceById(dev, mdev_gi_id)
            mdev_ci = pyhgml.hgmlGpuInstanceGetComputeInstanceById(
                mdev_gi,
                mdev_ci_id,
            )
            mdev_gi_info = pyhgml.hgmlGpuInstanceGetInfo(mdev_gi)
            mdev_ci_info = pyhgml.hgmlComputeInstanceGetInfo(mdev_ci)
            for dev_gi_prf_id in range(pyhgml.HGML_GPU_INSTANCE_PROFILE_COUNT):
                try:
                    dev_gi_prf = pyhgml.hgmlDeviceGetGpuInstanceProfileInfo(
                        dev,
                        dev_gi_prf_id,
                    )
                    if dev_gi_prf.id != mdev_gi_info.profileId:
                        continue
                except pyhgml.HGMLError:
                    continue

                for dev_ci_prf_id in range(
                    pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_COUNT,
                ):
                    for dev_cig_prf_id in range(
                        pyhgml.HGML_COMPUTE_INSTANCE_ENGINE_PROFILE_COUNT,
                    ):
                        try:
                            mdev_ci_prf = (
                                pyhgml.hgmlGpuInstanceGetComputeInstanceProfileInfo(
                                    mdev_gi,
                                    dev_ci_prf_id,
                                    dev_cig_prf_id,
                                )
                            )
                            if mdev_ci_prf.id != mdev_ci_info.profileId:
                                continue
                        except pyhgml.HGMLError:
                            continue

                        ci_slice = _get_compute_instance_slice(dev_ci_prf_id)
                        gi_slice = _get_gpu_instance_slice(dev_gi_prf_id)
                        if ci_slice == gi_slice:
                            if hasattr(dev_gi_prf, "name"):
                                mdev_name = dev_gi_prf.name
                            else:
                                gi_mem = round(
                                    math.ceil(dev_gi_prf.memorySizeMB >> 10),
                                )
                                mdev_name = f"{gi_slice}g.{gi_mem}gb"
                        elif hasattr(mdev_ci_prf, "name"):
                            mdev_name = mdev_ci_prf.name
                        else:
                            gi_mem = round(
                                math.ceil(dev_gi_prf.memorySizeMB >> 10),
                            )
                            mdev_name = f"{ci_slice}u.{gi_slice}g.{gi_mem}gb"

                        mdev_cores = mdev_ci_prf.multiprocessorCount

                        break

                break

            ret.append(
                {
                    "index": mdev_idx,
                    "name": mdev_name,
                    "uuid": mdev_uuid,
                    "driver_version": sys_driver_ver,
                    "runtime_version": sys_runtime_ver,
                    "runtime_version_original": sys_runtime_ver_original,
                    "compute_capability": dev_cc,
                    "cores": mdev_cores,
                    "cores_utilization": 0,
                    "memory": mdev_mem,
                    "memory_used": 0,
                    "memory_utilization": 0,
                    "memory_status": mdev_mem_status,
                    "temperature": None,
                    "power": dev_power,
                    "power_used": None,
                    "appendix": mdev_appendix,
                },
            )
    return ret


def _collect_mig_usage_targets(
    dev,
    dev_uuid: str,
    dev_mig_slots: int,
    dev_temp,
    dev_power_used,
) -> list[_MigUsageTarget]:
    """
    Collect usage metadata for a card's current MIG devices, leaving GPM
    utilization sampling to be batched once across all cards in the pass.

    Args:
        dev:
            The HGML device handle of the card hosting them.
        dev_uuid:
            The UUID of the physical card hosting them.
        dev_mig_slots:
            The number of MIG devices the card can host.
        dev_temp:
            The card's temperature.
        dev_power_used:
            The card's used power.

    Returns:
        The MIG usage targets for this card.

    """
    ret: list[_MigUsageTarget] = []
    gpm_supported: bool | None = None
    for mdev_idx in range(dev_mig_slots):
        # Suppressed per instance, not per card: one instance refusing its UUID
        # or its GPU instance id used to abort the loop, so every later instance
        # kept the inventory's defaults -- 0 % and 0 MiB, reported idle while it
        # may be running a workload. An empty slot raises here as well, which is
        # how it is skipped.
        with contextlib.suppress(pyhgml.HGMLError):
            mdev = pyhgml.hgmlDeviceGetMigDeviceHandleByIndex(dev, mdev_idx)
            if not mdev:
                continue

            mdev_uuid = pyhgml.hgmlDeviceGetUUID(mdev)

            mdev_mem, mdev_mem_used = _get_memory_info(mdev)
            mdev_mem_status = _get_memory_status(
                mdev,
                pyhgml.HGML_AGGREGATE_ECC,
                pyhgml.HGML_MEMORY_LOCATION_SRAM,
            )

            mdev_gi_id = pyhgml.hgmlDeviceGetGpuInstanceId(mdev)
            if gpm_supported is None:
                gpm_supported = _is_gpm_supported(dev)

            ret.append(
                _MigUsageTarget(
                    key=(dev_uuid, mdev_uuid, mdev_gi_id),
                    dev=dev,
                    gpu_instance_id=mdev_gi_id,
                    gpm_supported=gpm_supported,
                    usage=Device(
                        uuid=mdev_uuid,
                        cores_utilization=None,
                        memory_used=mdev_mem_used,
                        memory_utilization=get_utilization(mdev_mem_used, mdev_mem),
                        memory_status=mdev_mem_status,
                        # A MIG device reports neither temperature nor power, so it
                        # carries the card's.
                        temperature=dev_temp,
                        power_used=dev_power_used,
                    ),
                ),
            )
    return ret


def _get_gpu_instance_slice(dev_gi_prf_id: int) -> int:
    """
    Get the number of slices for a given GPU Instance Profile ID.

    Args:
        dev_gi_prf_id:
            The GPU Instance Profile ID.

    Returns:
        The number of slices.

    """
    match dev_gi_prf_id:
        case (
            pyhgml.HGML_GPU_INSTANCE_PROFILE_1_SLICE
            | pyhgml.HGML_GPU_INSTANCE_PROFILE_1_SLICE_REV1
            | pyhgml.HGML_GPU_INSTANCE_PROFILE_1_SLICE_REV2
        ):
            return 1
        case (
            pyhgml.HGML_GPU_INSTANCE_PROFILE_2_SLICE
            | pyhgml.HGML_GPU_INSTANCE_PROFILE_2_SLICE_REV1
        ):
            return 2
        case pyhgml.HGML_GPU_INSTANCE_PROFILE_3_SLICE:
            return 3
        case pyhgml.HGML_GPU_INSTANCE_PROFILE_4_SLICE:
            return 4
        case pyhgml.HGML_GPU_INSTANCE_PROFILE_6_SLICE:
            return 6
        case pyhgml.HGML_GPU_INSTANCE_PROFILE_7_SLICE:
            return 7
        case pyhgml.HGML_GPU_INSTANCE_PROFILE_8_SLICE:
            return 8

    msg = f"Invalid GPU Instance Profile ID: {dev_gi_prf_id}"
    raise AttributeError(msg)


def _get_compute_instance_slice(dev_ci_prf_id: int) -> int:
    """
    Get the number of slice for a given Compute Instance Profile ID.

    Args:
        dev_ci_prf_id:
            The Compute Instance Profile ID.

    Returns:
        The number of slice.

    """
    match dev_ci_prf_id:
        case (
            pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_1_SLICE
            | pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_1_SLICE_REV1
        ):
            return 1
        case pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_2_SLICE:
            return 2
        case pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_3_SLICE:
            return 3
        case pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_4_SLICE:
            return 4
        case pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_6_SLICE:
            return 6
        case pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_7_SLICE:
            return 7
        case pyhgml.HGML_COMPUTE_INSTANCE_PROFILE_8_SLICE:
            return 8

    msg = f"Invalid Compute Instance Profile ID: {dev_ci_prf_id}"
    raise AttributeError(msg)
