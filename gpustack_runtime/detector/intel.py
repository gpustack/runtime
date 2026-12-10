from __future__ import annotations as __future_annotations__

import logging
import threading
import time
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path

from .. import envs
from ..logging import debug_log_exception, debug_log_warning
from . import pyzes
from .__types__ import (
    Detector,
    Device,
    DeviceMemoryStatusEnum,
    Devices,
    ManufacturerEnum,
    Topology,
    merge_devices_usage,
)
from .__utils__ import (
    PCIDevice,
    byte_to_mebibyte,
    get_numa_node_by_bdf,
    get_pci_devices,
    get_utilization,
    map_numa_node_to_cpu_affinity,
)

logger = logging.getLogger(__name__)

# Intel PCI vendor ID, and the PCI class prefix of its GPUs: 0x03 covers the
# display controllers (VGA 0300, 3D 0302, Display 0380). The vendor ID alone is
# not selective, Intel NICs (02), bridges (06), NPUs (12), etc. share it.
_PCI_VENDOR_ID = "0x8086"
_PCI_CLASS_PREFIX = "0x03"

# `ze_device_properties_t.flags` bits of the Level Zero core API.
_ZE_DEVICE_FLAG_INTEGRATED = 0x1
_ZE_DEVICE_FLAG_SUBDEVICE = 0x2

# Sampling of the monotonic Sysman counters (engine active time, energy).
_FIRST_SAMPLE_WAIT = 0.1
_MIN_SAMPLE_INTERVAL_S = 0.05

_CAP_SYS_ADMIN = 21
_CAP_PERFMON = 38


@dataclass(frozen=True)
class _Card:
    """
    The identity of one Intel GPU, as Level Zero Sysman reports it.
    """

    bdf: str
    uid: str
    name: str
    vendor: str
    driver_version: str | None
    handle: object
    integrated: bool = False
    ordinal: int = 0
    """
    The position among the Level Zero devices of this process in PCI order, which
    an integrated GPU occupies as well. It is what `ZE_AFFINITY_MASK` selects by.
    """


class _SysmanState:
    """
    Process-wide Sysman state, guarded by a single lock.

    Level Zero handles stay valid for the life of the process, so the handles
    found by an identity detection are reused by every later usage query. The
    engine active time and the energy are monotonic counters: utilization and
    power are their rate between two samples, so the previous sample is kept.
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.handles: dict[str, object] = {}
        self.samples: dict[str, dict] = {}
        self.rates: dict[str, dict] = {}


_STATE = _SysmanState()


def _bdf_to_cdi_uid(bdf: str, pci_device_id: str) -> str:
    """
    Build the Intel CDI device name of a card.

    It is the name used by `intel-cdi-specs-generator --naming machine` and by
    the Intel GPU resource driver, e.g. `0000:2b:00.0` and `0xe211` give
    `0000-2b-00-0-0xe211`.
    """
    return f"{bdf.replace(':', '-').replace('.', '-')}-{pci_device_id.lower()}"


def _zes_enum(fn, handle, handle_type) -> list:
    """
    Run a Sysman `Enum*` call that returns an array of handles.
    """
    count = pyzes.c_uint32(0)
    if (
        fn(handle, pyzes.byref(count), None) != pyzes.ZE_RESULT_SUCCESS
        or not count.value
    ):
        return []
    arr = (handle_type * count.value)()
    if fn(handle, pyzes.byref(count), arr) != pyzes.ZE_RESULT_SUCCESS:
        return []
    return list(arr)


def _zes_devices() -> list:
    """
    List the Sysman devices that this process can see.
    """
    pyzes.zesInit()
    count = pyzes.c_uint32(0)
    if (
        pyzes.zesDriverGet(pyzes.byref(count), None) != pyzes.ZE_RESULT_SUCCESS
        or not count.value
    ):
        return []
    drivers = (pyzes.zes_driver_handle_t * count.value)()
    if pyzes.zesDriverGet(pyzes.byref(count), drivers) != pyzes.ZE_RESULT_SUCCESS:
        return []
    devices = []
    for drv in drivers:
        devices.extend(
            _zes_enum(pyzes.zesDeviceGet, drv, pyzes.zes_device_handle_t),
        )
    return devices


def _zes_identity(dev) -> _Card | None:
    """
    Read the identity of a Sysman device.

    Returns None for devices that are no root device of an Intel GPU: sub-devices
    (tiles, reported through their parent), and a device whose PCI address cannot
    be read, which would leave it without an identity. An integrated GPU is
    returned, marked as such: it takes a place in the numbering of Level Zero
    although it is not reported, as it is no inference accelerator.
    """
    props = pyzes.zes_device_properties_t()
    props.stype = pyzes.ZES_STRUCTURE_TYPE_DEVICE_PROPERTIES
    if pyzes.zesDeviceGetProperties(dev, pyzes.byref(props)) != pyzes.ZE_RESULT_SUCCESS:
        return None
    core = props.core
    if core.vendorId != 0x8086 or core.type != pyzes.ZE_DEVICE_TYPE_GPU:
        return None
    if core.flags & _ZE_DEVICE_FLAG_SUBDEVICE:
        return None

    pci = pyzes.zes_pci_properties_t()
    pci.stype = pyzes.ZES_STRUCTURE_TYPE_PCI_PROPERTIES
    if (
        pyzes.zesDevicePciGetProperties(dev, pyzes.byref(pci))
        != pyzes.ZE_RESULT_SUCCESS
    ):
        return None
    a = pci.address
    addr = f"{a.domain:04x}:{a.bus:02x}:{a.device:02x}.{a.function:x}"

    def text(raw) -> str:
        return bytes(raw).split(b"\0")[0].decode(errors="replace")

    return _Card(
        bdf=addr,
        uid=_bdf_to_cdi_uid(addr, f"0x{core.deviceId:04x}"),
        name=text(props.modelName) or text(core.name) or "Intel XPU",
        vendor=text(props.vendorName),
        driver_version=text(props.driverVersion) or None,
        handle=dev,
        integrated=bool(core.flags & _ZE_DEVICE_FLAG_INTEGRATED),
    )


def _enumerate() -> list[_Card]:
    """
    List the Intel GPUs that Level Zero shows to this process, and keep their
    handles for the usage queries.

    Level Zero lists only what the process can reach, so a container that was
    given some of the cards sees exactly those, which sysfs alone cannot tell.

    The cards are in PCI order and carry their Level Zero ordinal, which counts
    an integrated GPU that is left out of the result.
    """
    roots = []
    for dev in _zes_devices():
        card = _zes_identity(dev)
        if card is not None:
            roots.append(card)
    roots.sort(key=lambda c: c.bdf)
    cards = [
        replace(card, ordinal=ordinal)
        for ordinal, card in enumerate(roots)
        if not card.integrated
    ]
    with _STATE.lock:
        _STATE.handles = {card.bdf: card.handle for card in cards}
    return cards


def _zes_memory(dev) -> tuple[int, int, int | None]:
    """
    Read the memory of a device: total and free bytes, and the worst health.
    """
    total = free = 0
    health = None
    for mem in _zes_enum(pyzes.zesDeviceEnumMemoryModules, dev, pyzes.zes_mem_handle_t):
        state = pyzes.zes_mem_state_t()
        state.stype = pyzes.ZES_STRUCTURE_TYPE_MEM_STATE
        if pyzes.zesMemoryGetState(mem, pyzes.byref(state)) != pyzes.ZE_RESULT_SUCCESS:
            continue
        total += state.size
        free += state.free
        health = max(health or 0, state.health)
    return total, free, health


def _memory_status(health: int | None) -> DeviceMemoryStatusEnum:
    """
    Derive the memory status from the Sysman memory health.

    Only a readable verdict can condemn a card: an unknown or unreadable health
    is healthy, as in the other detectors. A degraded memory still works, only
    critical or replace is unhealthy. This detector has no operator counterpart
    to align with, since the operator does not support Intel yet.
    """
    if envs.GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK or health is None:
        return DeviceMemoryStatusEnum.HEALTHY
    if health in (
        pyzes.ZES_MEM_HEALTH_CRITICAL,
        pyzes.ZES_MEM_HEALTH_REPLACE,
    ):
        return DeviceMemoryStatusEnum.UNHEALTHY
    return DeviceMemoryStatusEnum.HEALTHY


def _zes_temperature(dev) -> float | None:
    """
    Read the GPU core temperature, or the hottest sensor if none is of GPU type.
    """
    gpu: list[float] = []
    other: list[float] = []
    for sensor in _zes_enum(
        pyzes.zesDeviceEnumTemperatureSensors,
        dev,
        pyzes.zes_temp_handle_t,
    ):
        v = pyzes.c_double(0)
        if (
            pyzes.zesTemperatureGetState(sensor, pyzes.byref(v))
            != pyzes.ZE_RESULT_SUCCESS
        ):
            continue
        props = pyzes.zes_temp_properties_t()
        props.stype = pyzes.ZES_STRUCTURE_TYPE_TEMP_PROPERTIES
        is_gpu = (
            pyzes.zesTemperatureGetProperties(sensor, pyzes.byref(props))
            == pyzes.ZE_RESULT_SUCCESS
            and props.type == pyzes.ZES_TEMP_SENSORS_GPU
        )
        (gpu if is_gpu else other).append(v.value)
    temps = gpu or other
    return max(temps) if temps else None


def _zes_counters(dev) -> dict:
    """
    Read the monotonic counters: engine group ALL active time and card energy.
    """
    out: dict = {"wall": time.monotonic()}
    for eng in _zes_enum(
        pyzes.zesDeviceEnumEngineGroups,
        dev,
        pyzes.zes_engine_handle_t,
    ):
        props = pyzes.zes_engine_properties_t()
        props.stype = pyzes.ZES_STRUCTURE_TYPE_ENGINE_PROPERTIES
        if (
            pyzes.zesEngineGetProperties(eng, pyzes.byref(props))
            != pyzes.ZE_RESULT_SUCCESS
        ):
            continue
        if props.type != pyzes.ZES_ENGINE_GROUP_ALL or props.onSubdevice:
            continue
        stats = pyzes.zes_engine_stats_t()
        if (
            pyzes.zesEngineGetActivity(eng, pyzes.byref(stats))
            == pyzes.ZE_RESULT_SUCCESS
        ):
            out["active"] = (stats.activeTime, stats.timestamp)
            break
    for pwr in _zes_enum(pyzes.zesDeviceEnumPowerDomains, dev, pyzes.zes_pwr_handle_t):
        props = pyzes.zes_power_properties_t()
        props.stype = pyzes.ZES_STRUCTURE_TYPE_POWER_PROPERTIES
        if (
            pyzes.zesPowerGetProperties(pwr, pyzes.byref(props))
            != pyzes.ZE_RESULT_SUCCESS
        ):
            continue
        if props.onSubdevice:
            continue
        energy = pyzes.zes_power_energy_counter_t()
        if (
            pyzes.zesPowerGetEnergyCounter(pwr, pyzes.byref(energy))
            == pyzes.ZE_RESULT_SUCCESS
        ):
            out["energy"] = (energy.energy, energy.timestamp)
            break
    return out


def _counters_rates(
    prev: dict,
    cur: dict,
    prev_rates: dict | None = None,
) -> dict:
    """
    Turn two counter samples into a utilization (0 to 1) and a power (watt).

    A duplicate timestamp (`d_ts == 0`) keeps the previous rate for that
    counter; a missing, wrapped or reset counter yields no rate rather than a
    stale or wrong one.
    """
    rates: dict = {}
    if "active" in prev and "active" in cur:
        d_active = cur["active"][0] - prev["active"][0]
        d_ts = cur["active"][1] - prev["active"][1]
        if d_ts > 0 and d_active >= 0:
            rates["util"] = min(d_active / d_ts, 1.0)
        elif d_ts == 0 and prev_rates and "util" in prev_rates:
            rates["util"] = prev_rates["util"]
    if "energy" in prev and "energy" in cur:
        d_e = cur["energy"][0] - prev["energy"][0]  # microjoule
        d_t = cur["energy"][1] - prev["energy"][1]  # microsecond
        if d_t > 0 and d_e >= 0:
            rates["power"] = d_e / d_t  # watt
        elif d_t == 0 and prev_rates and "power" in prev_rates:
            rates["power"] = prev_rates["power"]
    return rates


def _utilization_percent(rates: dict) -> float | None:
    """
    Get the core utilization in percentage out of the rates of a card.

    None if there is no rate, e.g. when the card has no engine group that Sysman
    can read, as in a VM, or when only one sample has been taken so far. An idle
    card is 0, which must not be confused with a card that cannot be measured.
    """
    util = rates.get("util")
    return None if util is None else util * 100


def _sample_interval_too_short(prev: dict, cur: dict) -> bool:
    """
    Whether two samples are too close for a stable rate, which would show as a
    spike on back-to-back polls.

    Uses the host monotonic clock because Xe engine timestamps are in PMU ticks
    (not microseconds) and energy counters require elevated permissions.
    """
    if "wall" not in prev or "wall" not in cur:
        return False
    return 0 <= (cur["wall"] - prev["wall"]) < _MIN_SAMPLE_INTERVAL_S


def _sample_rates(handles: dict[str, object]) -> dict[str, dict]:
    """
    Sample the counters of the given devices and return their rates by address.

    A device sampled for the first time gets a second sample after a short
    wait. Within the minimum interval, the previous rates are returned.
    """
    ret: dict[str, dict] = {}
    with _STATE.lock:
        first = {bdf for bdf in handles if bdf not in _STATE.samples}
        for bdf in first:
            _STATE.samples[bdf] = _zes_counters(handles[bdf])
    if first:
        # The lock is not held while waiting, so that other threads can still
        # enumerate or read their handles.
        time.sleep(_FIRST_SAMPLE_WAIT)
    with _STATE.lock:
        for bdf, handle in handles.items():
            cur = _zes_counters(handle)
            prev = _STATE.samples.get(bdf, {})
            if bdf not in first and _sample_interval_too_short(prev, cur):
                ret[bdf] = _STATE.rates.get(bdf, {})
                continue
            rates = _counters_rates(prev, cur, _STATE.rates.get(bdf))
            _STATE.rates[bdf] = rates
            _STATE.samples[bdf] = cur
            ret[bdf] = rates
    return ret


def _effective_capabilities() -> int | None:
    """
    Read the effective capability set of this process, None if unreadable.
    """
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("CapEff:"):
                return int(line.split()[1], 16)
    except (OSError, ValueError):
        return None
    return None


@lru_cache(maxsize=1)
def _can_read_usage() -> bool:
    """
    Check whether this process may read full usage metrics of the cards.

    The Xe driver reports engine activity (and, on kernels 6.11-6.16, used VRAM)
    only to callers with `CAP_PERFMON` (or `CAP_SYS_ADMIN`). Without it,
    utilization is reported as None and on older kernels memory usage appears
    as 0. Warn once about it.
    """
    caps = _effective_capabilities()
    if caps is None or caps & ((1 << _CAP_PERFMON) | (1 << _CAP_SYS_ADMIN)):
        return True
    logger.warning(
        "Intel GPU utilization is not readable without CAP_PERFMON (and memory "
        "usage is reported as 0 on kernels 6.11-6.16), "
        "run the worker privileged or add `--cap-add PERFMON`",
    )
    return False


def _get_drm_ids(bdf: str) -> tuple[int | None, int | None]:
    """
    Get the DRM card ID and renderD ID of the device at the given address.
    """
    card_id = None
    renderd_id = None
    drm_path = Path(f"/sys/bus/pci/devices/{bdf}/drm")
    if drm_path.exists():
        for dir_path in drm_path.iterdir():
            if dir_path.name.startswith("card") and dir_path.name[4:].isdigit():
                card_id = int(dir_path.name[4:])
            elif dir_path.name.startswith("renderD") and dir_path.name[7:].isdigit():
                renderd_id = int(dir_path.name[7:])
    return card_id, renderd_id


class IntelDetector(Detector):
    """
    Detect Intel GPUs (e.g. Arc Pro B60) with Level Zero Sysman.

    Level Zero is the inventory, so a container sees the cards it was given and
    no others. Sysfs supplies what Level Zero does not: the DRM node numbers and
    the NUMA node.
    The device uuid is the Intel CDI device name, so a card can be requested as
    `intel.com/gpu=<uuid>` through CDI.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check if the Intel detector is supported.

        Like the other detectors, it only tells whether the vendor library can be
        used: the cards themselves are left to `detect_info`. The answer is cached
        for the life of the process, so it must not depend on which cards are
        visible at the moment it is first asked.

        Returns:
            True if enabled, an Intel GPU is on the PCI bus and Level Zero
            Sysman initializes, False otherwise.

        """
        supported = False
        if envs.GPUSTACK_RUNTIME_DETECT.lower() not in ("auto", "intel"):
            logger.debug("Intel detection is disabled by environment variable")
            return supported

        pci_devs = IntelDetector.detect_pci_devices()
        if not pci_devs and not envs.GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK:
            logger.debug("No Intel PCI devices found")
            return supported

        try:
            pyzes.zesInit()
            supported = True
        except Exception:
            debug_log_exception(logger, "Failed to initialize Level Zero Sysman")

        return supported

    @staticmethod
    @lru_cache(maxsize=1)
    def detect_pci_devices() -> dict[str, PCIDevice]:
        """
        List the Intel display controllers on the PCI bus, by address.

        Returns:
            The PCI devices, empty if there is none. Sysfs shows every card of
            the host, also those a container was not given.

        """
        # See https://pcisig.com/membership/member-companies?combine=Intel.
        pci_devs = get_pci_devices(
            vendor=_PCI_VENDOR_ID,
            class_prefix=_PCI_CLASS_PREFIX,
        )
        return {dev.address: dev for dev in pci_devs}

    def __init__(self):
        super().__init__(ManufacturerEnum.INTEL)

    def detect_info(self) -> Devices | None:
        """
        Detect the Intel GPU inventory, without usage metrics.

        The index of a device is its Level Zero ordinal in PCI order, the one
        `ZE_AFFINITY_MASK` selects by. An integrated GPU, which is not reported,
        occupies an ordinal too, so the indexes can start above 0.

        Returns:
            The devices sorted by PCI address, or None if not supported.

        """
        if not self.is_supported():
            return None

        ret: Devices = []
        try:
            for card in _enumerate():
                appendix = {"pci_bdf": card.bdf}
                if card.vendor:
                    appendix["vendor"] = card.vendor
                card_id, renderd_id = _get_drm_ids(card.bdf)
                if card_id is not None:
                    appendix["card_id"] = card_id
                if renderd_id is not None:
                    appendix["renderd_id"] = renderd_id
                numa = get_numa_node_by_bdf(card.bdf)
                if numa:
                    appendix["numa"] = numa
                total, _, health = _zes_memory(card.handle)
                ret.append(
                    Device(
                        manufacturer=self.manufacturer,
                        index=card.ordinal,
                        name=card.name,
                        uuid=card.uid,
                        driver_version=card.driver_version,
                        memory=byte_to_mebibyte(total),
                        memory_status=_memory_status(health),
                        appendix=appendix,
                    ),
                )
        except Exception:
            debug_log_exception(logger, "Failed to process Intel devices fetching")
            raise
        return ret

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Fetch the usage of the Intel GPUs and merge it into the given devices.

        The identity of the given devices is trusted, so only the usage is
        queried, through the handles an identity detection found.

        Args:
            devices: The devices to refresh, detected if None.

        Returns:
            The given devices, refreshed, or None if not supported.

        """
        if not self.is_supported():
            return None

        if devices is None:
            devices = self.detect_info()
            if devices is None:
                return None

        mine = [d for d in devices if d.manufacturer == self.manufacturer]
        handles = self._handles_of(mine)
        if not handles:
            return devices

        # Warn once if CAP_PERFMON is missing.
        _can_read_usage()
        rates = _sample_rates(handles)

        usages: Devices = []
        for dev in mine:
            bdf = (dev.appendix or {}).get("pci_bdf")
            if bdf not in handles:
                continue
            try:
                total, free, health = _zes_memory(handles[bdf])
                used = byte_to_mebibyte(total - free)
                usages.append(
                    Device(
                        uuid=dev.uuid,
                        cores_utilization=_utilization_percent(rates[bdf]),
                        memory_used=used,
                        memory_utilization=get_utilization(
                            used,
                            byte_to_mebibyte(total),
                        ),
                        memory_status=_memory_status(health),
                        temperature=_zes_temperature(handles[bdf]),
                        power_used=rates[bdf].get("power"),
                    ),
                )
            except Exception:
                debug_log_warning(
                    logger,
                    "Failed to fetch the usage of Intel device %s",
                    dev.uuid,
                )
        return merge_devices_usage(devices, usages)

    @staticmethod
    def _handles_of(devices: Devices) -> dict[str, object]:
        """
        Find the Sysman handles of the given devices by PCI address, looking
        the devices up again if one is not known.
        """
        bdfs = [bdf for d in devices if (bdf := (d.appendix or {}).get("pci_bdf"))]
        with _STATE.lock:
            known = dict(_STATE.handles)
        if any(bdf not in known for bdf in bdfs):
            _enumerate()
            with _STATE.lock:
                known = dict(_STATE.handles)
        return {bdf: known[bdf] for bdf in bdfs if bdf in known}

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get the topology of the Intel GPUs.

        Only the NUMA and CPU affinities are known, the distances are not.

        Args:
            devices: The devices to describe, detected if None.

        Returns:
            The topology, or None if not supported.

        """
        if devices is None:
            devices = self.detect_info()
            if devices is None:
                return None

        ret = Topology(
            manufacturer=self.manufacturer,
            devices_count=len(devices),
        )
        for i, dev in enumerate(devices):
            ret.devices_numa_affinities[i] = (dev.appendix or {}).get("numa", "")
            ret.devices_cpu_affinities[i] = map_numa_node_to_cpu_affinity(
                ret.devices_numa_affinities[i],
            )
        return ret
