from __future__ import annotations as __future_annotations__

import contextlib
import logging
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from .. import envs
from ..logging import debug_log_exception
from . import pyxpuml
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
    _load_pci_devices_by_bdf,
    byte_to_mebibyte,
    get_numa_node_by_bdf,
    get_pci_device_distance,
    get_pci_devices,
    get_utilization,
    map_numa_node_to_cpu_affinity,
    normalize_pci_bdf,
)

logger = logging.getLogger(__name__)

_PCI_VENDOR_IDS = ["0x1d22", "0x2057"]
_PCI_CLASS_PREFIXES = ["0x0780", "0x03", "0x0b", "0x12"]
_CONTROL_DEVICE_MINOR = 255
_VALUE_NOT_AVAILABLE_U32 = 0xFFFFFFFF
_SYSFS_PCI_DEVICES_PATH = "/sys/bus/pci/devices"
_LEADING_VENDOR_PREFIX = re.compile(r"^(?:kunlunxin|xpu)[\s_-]+", re.IGNORECASE)
_UNSIGNED_INT_RE = re.compile(r"^\d+$")

_UNQUERYABLE_ERRORS = frozenset(
    {
        pyxpuml.XPUML_ERROR_XPU_IS_LOST,
        pyxpuml.XPUML_ERROR_RESET_REQUIRED,
        pyxpuml.XPUML_ERROR_TIMEOUT,
        pyxpuml.XPUML_ERROR_IRQ_ISSUE,
        pyxpuml.XPUML_ERROR_CORRUPTED_INFOROM,
        pyxpuml.XPUML_ERROR_IN_USE,
        pyxpuml.XPUML_ERROR_OPERATING_SYSTEM,
        pyxpuml.XPUML_ERROR_UNKNOWN,
    },
)


@dataclass
class _DetectedCard:
    bdf: str
    minor: int
    uuid: str
    name: str
    driver_version: str | None
    memory_total: int
    memory_used: int
    memory_utilization: float
    cores_utilization: int
    memory_status: DeviceMemoryStatusEnum
    temperature: int | None
    power_used: int | float | None


class KunlunxinDetector(Detector):
    """
    Detect Kunlunxin XPUs through XPUML.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check whether XPUML is available and Kunlunxin detection is enabled.

        Returns:
            True if Kunlunxin detection can run, False otherwise.

        """
        if envs.GPUSTACK_RUNTIME_DETECT.lower() not in ("auto", "kunlunxin"):
            logger.debug("Kunlunxin detection is disabled by environment variable")
            return False
        if (
            not KunlunxinDetector.detect_pci_devices()
            and not envs.GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK
        ):
            logger.debug("No Kunlunxin PCI devices found")
            return False
        try:
            pyxpuml.xpumlInit()
        except Exception:
            debug_log_exception(logger, "Failed to initialize XPUML")
            return False
        return True

    @staticmethod
    @lru_cache(maxsize=1)
    def detect_pci_devices() -> dict[str, PCIDevice]:
        """
        List Kunlunxin PCI devices on the host, keyed by PCI address.

        Returns:
            The PCI devices, empty if there is none.

        """
        pci_devs = get_pci_devices(
            vendor=_PCI_VENDOR_IDS,
            class_prefix=_PCI_CLASS_PREFIXES,
        )
        return {dev.address: dev for dev in pci_devs}

    def __init__(self):
        super().__init__(ManufacturerEnum.KUNLUNXIN)

    def detect_info(self) -> Devices | None:
        """
        Detect Kunlunxin XPU inventory without usage metrics.

        Returns:
            A list of detected devices, or None if Kunlunxin is not supported.

        """
        if not self.is_supported():
            return None
        return _detect_devices(include_usage=False)

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Refresh Kunlunxin XPU usage, merged into the given devices in place.

        Args:
            devices:
                The devices to refresh, matched by UUID. If None, detects the
                device inventory first.

        Returns:
            The devices carrying current usage, or None if not supported.

        """
        if not self.is_supported():
            return None
        if devices is None:
            return _detect_devices(include_usage=True)
        if not devices:
            return devices
        try:
            pyxpuml.xpumlInit()
            return merge_devices_usage(devices, _query_usages(devices))
        except pyxpuml.XPUMLError:
            debug_log_exception(logger, "Failed to fetch Kunlunxin device usage")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process Kunlunxin device usage")
            raise

    def _detect_combined(self) -> Devices | None:
        """
        Detect inventory and usage through one XPUML device enumeration.

        Returns:
            A list of detected devices, or None if Kunlunxin is not supported.

        """
        if not self.is_supported():
            return None
        return _detect_devices(include_usage=True)

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get PCIe and NUMA topology for Kunlunxin XPUs via sysfs.

        Args:
            devices:
                The devices to describe, detected if None.

        Returns:
            The Topology object, or None if Kunlunxin is not supported.

        """
        if devices is None:
            devices = self.detect_info()
            if devices is None:
                return None

        ret = Topology(
            manufacturer=self.manufacturer,
            devices_count=len(devices),
        )

        bdfs: list[str | None] = []
        for i, dev in enumerate(devices):
            appendix = dev.appendix or {}
            raw_bdf = appendix.get("bdf")
            bdf = normalize_pci_bdf(raw_bdf) if raw_bdf else None
            bdfs.append(bdf)
            ret.appendices[i] = {
                "index": dev.index,
                "bdf": bdf,
                "uuid": dev.uuid,
                "name": dev.name,
            }
            numa = appendix.get("numa") or ""
            ret.devices_numa_affinities[i] = numa
            ret.devices_cpu_affinities[i] = map_numa_node_to_cpu_affinity(numa)

        valid_bdfs = [bdf for bdf in bdfs if bdf]
        pci_devices = _load_pci_devices_by_bdf(valid_bdfs) if valid_bdfs else {}

        for i in range(len(devices)):
            for j in range(i + 1, len(devices)):
                distance = get_pci_device_distance(
                    bdfs[i],
                    bdfs[j],
                    pci_devices=pci_devices,
                )
                ret.devices_distances[i][j] = distance
                ret.devices_distances[j][i] = distance

        return ret


def _normalize_device_name(raw_name: str) -> str:
    """
    Trim whitespace and strip leading Kunlunxin/XPU prefixes when a non-empty
    model name remains.
    """
    name = raw_name.strip()
    if not name:
        return ""
    while True:
        trimmed = _LEADING_VENDOR_PREFIX.sub("", name).strip()
        if not trimmed or trimmed == name:
            break
        name = trimmed
    return name


def _extract_bdf(pci: Any) -> str:
    raw = getattr(pci, "busId", None)
    normalized = normalize_pci_bdf(raw)
    if normalized is not None:
        return normalized
    if isinstance(raw, bytes):
        return raw.decode("utf-8", errors="ignore").strip().lower()
    if isinstance(raw, str):
        return raw.strip().lower()
    return ""


def _read_sriov_numvfs(bdf: str) -> int:
    """
    Read /sys/bus/pci/devices/<bdf>/sriov_numvfs.

    Missing file returns 0. Non-ENOENT errors and malformed or negative values
    raise so the caller can treat the card as unqueryable.
    """
    if not bdf:
        return 0
    path = Path(_SYSFS_PCI_DEVICES_PATH) / bdf / "sriov_numvfs"
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return 0
    text = raw.strip()
    value = int(text)
    if value < 0:
        msg = f"Unexpected negative sriov_numvfs {value} in {path}"
        raise ValueError(msg)
    return value


def _verify_sysfs_minor(bdf: str, minor: int) -> None:
    """
    Cross-check /sys/bus/pci/devices/<bdf>/kunlun/xpu<minor>/dev when present.
    """
    if not bdf:
        return
    path = Path(_SYSFS_PCI_DEVICES_PATH) / bdf / "kunlun" / f"xpu{minor}" / "dev"
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    except OSError as e:
        msg = f"Failed to read {path}: {e}"
        raise RuntimeError(msg) from e

    trimmed = raw.strip()
    parts = trimmed.split(":")
    if (
        len(parts) != 2
        or not _UNSIGNED_INT_RE.match(parts[0].strip())
        or not _UNSIGNED_INT_RE.match(parts[1].strip())
    ):
        msg = f"Invalid major:minor format in {path}: {trimmed!r}"
        raise RuntimeError(msg)

    sysfs_minor = int(parts[1].strip())
    if sysfs_minor != minor:
        msg = f"Sysfs {path} reports minor {sysfs_minor}, expected {minor}"
        raise RuntimeError(msg)


def _is_unqueryable_device_error(error: pyxpuml.XPUMLError) -> bool:
    return error.value in _UNQUERYABLE_ERRORS


def _clamp_utilization(value: int) -> int:
    if (
        value in (pyxpuml.XPUML_VALUE_NOT_AVAILABLE, _VALUE_NOT_AVAILABLE_U32)
        or value < 0
    ):
        return 0
    return min(value, 100)


def _read_temperature(handle: Any) -> tuple[int | None, bool]:
    try:
        temp = pyxpuml.xpumlDeviceGetTemperature(
            handle,
            pyxpuml.XPUML_TEMPERATURE_XPU,
        )
    except pyxpuml.XPUMLError:
        return None, False
    if (
        temp in (pyxpuml.XPUML_VALUE_NOT_AVAILABLE, _VALUE_NOT_AVAILABLE_U32)
        or temp < 0
    ):
        return None, False
    return temp, True


def _read_power_used(handle: Any) -> int | float | None:
    try:
        power = pyxpuml.xpumlDeviceGetPowerUsage(handle)
    except pyxpuml.XPUMLError:
        return None
    if power in (pyxpuml.XPUML_VALUE_NOT_AVAILABLE, _VALUE_NOT_AVAILABLE_U32):
        return None
    return max(0, power) / 1000


def _get_memory_status(
    handle: Any,
    used_global_memory: int,
    *,
    cached_util: Any = None,
    cached_temp_valid: bool | None = None,
) -> DeviceMemoryStatusEnum:
    """
    Evaluate Kunlunxin device health when health checks are enabled.

    Fails open (HEALTHY) on unsupported or driver errors.
    """
    if envs.GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK:
        return DeviceMemoryStatusEnum.HEALTHY

    with contextlib.suppress(pyxpuml.XPUMLError):
        state = pyxpuml.xpumlDeviceGetState(handle)
        if state in (
            pyxpuml.XPUML_DEVICE_STATE_ERROR,
            pyxpuml.XPUML_DEVICE_STATE_IN_EXCEPTION,
        ):
            return DeviceMemoryStatusEnum.UNHEALTHY

    with contextlib.suppress(pyxpuml.XPUMLError):
        ecc_errors = pyxpuml.xpumlDeviceGetTotalEccErrors(
            handle,
            pyxpuml.XPUML_MEMORY_ERROR_TYPE_UNCORRECTED,
            pyxpuml.XPUML_VOLATILE_ECC,
        )
        if ecc_errors > 0:
            return DeviceMemoryStatusEnum.UNHEALTHY

    # Evaluate the P800 idle sensor-fault signature only when used memory is 0.
    if used_global_memory != 0:
        return DeviceMemoryStatusEnum.HEALTHY

    util_ok = False
    xpu_util = 0
    if cached_util is not None:
        util_ok = True
        xpu_util = cached_util.xpu
    else:
        with contextlib.suppress(pyxpuml.XPUMLError):
            util = pyxpuml.xpumlDeviceGetUtilizationRates(handle)
            util_ok = True
            xpu_util = util.xpu

    if not util_ok or xpu_util != 100:
        return DeviceMemoryStatusEnum.HEALTHY

    if cached_temp_valid is not None:
        temp_readable = cached_temp_valid
    else:
        _, temp_readable = _read_temperature(handle)
    if temp_readable:
        return DeviceMemoryStatusEnum.HEALTHY

    procs_ok = False
    proc_count = 0
    try:
        procs = pyxpuml.xpumlDeviceGetComputeRunningProcesses(handle)
        procs_ok = True
        proc_count = len(procs)
    except pyxpuml.XPUMLError as e:
        if e.value in (
            pyxpuml.XPUML_ERROR_NOT_FOUND,
            pyxpuml.XPUML_ERROR_NO_DATA,
        ):
            procs_ok = True
            proc_count = 0

    if procs_ok and proc_count == 0:
        return DeviceMemoryStatusEnum.UNHEALTHY

    return DeviceMemoryStatusEnum.HEALTHY


def _detect_devices(include_usage: bool) -> Devices:
    """
    Query Kunlunxin device inventory and optionally usage through XPUML.
    """
    try:
        pyxpuml.xpumlInit()
        return _query_devices(include_usage=include_usage)
    except pyxpuml.XPUMLError:
        debug_log_exception(logger, "Failed to fetch Kunlunxin devices")
        raise
    except Exception:
        debug_log_exception(logger, "Failed to process Kunlunxin devices")
        raise


def _query_devices(include_usage: bool) -> Devices:
    driver_version: str | None = None
    with contextlib.suppress(pyxpuml.XPUMLError):
        driver_version = pyxpuml.xpumlSystemGetDriverVersion() or None

    cards: list[_DetectedCard] = []
    seen_uuids: set[str] = set()
    seen_minors: set[int] = set()

    for dev_idx in range(pyxpuml.xpumlDeviceGetCount()):
        try:
            handle = pyxpuml.xpumlDeviceGetHandleByIndex(dev_idx)
            uuid = pyxpuml.xpumlDeviceGetUUID(handle).strip()
            raw_name = pyxpuml.xpumlDeviceGetName(handle)
            pci = pyxpuml.xpumlDeviceGetPciInfo(handle)
        except pyxpuml.XPUMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Kunlunxin device %d, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        bdf = _extract_bdf(pci)
        try:
            num_vfs = _read_sriov_numvfs(bdf)
        except (OSError, ValueError) as e:
            logger.debug(
                "Failed to read sriov_numvfs for Kunlunxin device %d (%s), skipping it: %s",
                dev_idx,
                bdf,
                e,
            )
            continue
        if num_vfs > 0:
            logger.debug(
                "Skipping Kunlunxin SR-IOV PF %d (%s) with %d active VFs",
                dev_idx,
                bdf,
                num_vfs,
            )
            continue

        try:
            memory = pyxpuml.xpumlDeviceGetMemoryInfo(handle)
        except pyxpuml.XPUMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Kunlunxin device %d memory info, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        name = _normalize_device_name(raw_name)
        memory_total = byte_to_mebibyte(memory.totalGlobalMemory)
        if not name or not uuid or memory_total <= 0:
            logger.debug(
                "Skipping Kunlunxin device %d: invalid name, UUID, or memory total",
                dev_idx,
            )
            continue

        try:
            minor = pyxpuml.xpumlDeviceGetMinorNumber(handle)
        except pyxpuml.XPUMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Kunlunxin device %d minor number, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        if minor < 0 or minor >= _CONTROL_DEVICE_MINOR:
            msg = (
                f"Invalid XPUML minor number {minor} at enumeration index {dev_idx}: "
                f"minor >= {_CONTROL_DEVICE_MINOR} is reserved for /dev/xpuctrl"
            )
            raise RuntimeError(msg)

        _verify_sysfs_minor(bdf, minor)

        if uuid in seen_uuids:
            msg = f"Duplicate XPUML device UUID {uuid!r} at enumeration index {dev_idx}"
            raise RuntimeError(msg)
        if minor in seen_minors:
            msg = (
                f"Duplicate XPUML physical minor {minor} at enumeration index {dev_idx}"
            )
            raise RuntimeError(msg)

        memory_used = 0
        memory_utilization = 0.0
        cores_utilization = 0
        temperature: int | None = None
        power_used: int | float | None = None
        if include_usage:
            try:
                utilization = pyxpuml.xpumlDeviceGetUtilizationRates(handle)
            except pyxpuml.XPUMLError as e:
                if not _is_unqueryable_device_error(e):
                    raise
                logger.debug(
                    "Failed to query Kunlunxin device %d utilization, skipping it: %s",
                    dev_idx,
                    e,
                )
                continue
            memory_used = max(0, byte_to_mebibyte(memory.usedGlobalMemory))
            memory_utilization = get_utilization(memory_used, memory_total)
            cores_utilization = _clamp_utilization(utilization.xpu)
            temperature, temp_valid = _read_temperature(handle)
            power_used = _read_power_used(handle)
            memory_status = _get_memory_status(
                handle,
                memory.usedGlobalMemory,
                cached_util=utilization,
                cached_temp_valid=temp_valid,
            )
        else:
            memory_status = _get_memory_status(handle, memory.usedGlobalMemory)

        seen_uuids.add(uuid)
        seen_minors.add(minor)
        cards.append(
            _DetectedCard(
                bdf=bdf,
                minor=minor,
                uuid=uuid,
                name=name,
                driver_version=driver_version,
                memory_total=memory_total,
                memory_used=memory_used,
                memory_utilization=memory_utilization,
                cores_utilization=cores_utilization,
                memory_status=memory_status,
                temperature=temperature,
                power_used=power_used,
            ),
        )

    cards.sort(key=lambda c: (c.bdf, c.minor, c.uuid))

    devices: Devices = []
    for logical_idx, card in enumerate(cards):
        index = (
            card.minor
            if envs.GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY
            else logical_idx
        )
        appendix: dict[str, Any] = {
            "minor_number": card.minor,
            "bdf": card.bdf,
        }
        numa = get_numa_node_by_bdf(card.bdf)
        if numa:
            appendix["numa"] = numa

        devices.append(
            Device(
                manufacturer=ManufacturerEnum.KUNLUNXIN,
                index=index,
                name=card.name,
                uuid=card.uuid,
                driver_version=card.driver_version,
                memory=card.memory_total,
                memory_status=card.memory_status,
                memory_used=card.memory_used,
                cores_utilization=card.cores_utilization,
                memory_utilization=card.memory_utilization,
                temperature=card.temperature,
                power_used=card.power_used,
                appendix=appendix,
            ),
        )

    return devices


def _query_usages(devices: Devices) -> Devices:
    """
    Query live usage and health for previously detected Kunlunxin devices.

    Any previously detected UUID missing from the current pass (due to an
    unqueryable card error or disappeared handle) is explicitly reported as
    UNHEALTHY so it never retains a stale cached HEALTHY status.
    """
    target_uuids = {dev.uuid for dev in devices if dev.uuid}
    usages: Devices = []
    seen_uuids: set[str] = set()
    queried_uuids: set[str] = set()

    for dev_idx in range(pyxpuml.xpumlDeviceGetCount()):
        try:
            handle = pyxpuml.xpumlDeviceGetHandleByIndex(dev_idx)
            uuid = pyxpuml.xpumlDeviceGetUUID(handle).strip()
        except pyxpuml.XPUMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Kunlunxin device %d usage identity, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        if not uuid:
            continue
        if uuid in seen_uuids:
            msg = f"Duplicate XPUML device UUID {uuid!r} at enumeration index {dev_idx}"
            raise RuntimeError(msg)
        seen_uuids.add(uuid)

        if uuid not in target_uuids:
            continue

        try:
            memory = pyxpuml.xpumlDeviceGetMemoryInfo(handle)
            utilization = pyxpuml.xpumlDeviceGetUtilizationRates(handle)
        except pyxpuml.XPUMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Kunlunxin device %d usage, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        memory_total = byte_to_mebibyte(memory.totalGlobalMemory)
        if memory_total <= 0:
            logger.debug(
                "Skipping Kunlunxin device %d usage: invalid memory total",
                dev_idx,
            )
            continue

        memory_used = max(0, byte_to_mebibyte(memory.usedGlobalMemory))
        memory_utilization = get_utilization(memory_used, memory_total)
        cores_utilization = _clamp_utilization(utilization.xpu)
        temperature, temp_valid = _read_temperature(handle)
        power_used = _read_power_used(handle)
        memory_status = _get_memory_status(
            handle,
            memory.usedGlobalMemory,
            cached_util=utilization,
            cached_temp_valid=temp_valid,
        )

        queried_uuids.add(uuid)
        usages.append(
            Device(
                uuid=uuid,
                cores_utilization=cores_utilization,
                memory_used=memory_used,
                memory_utilization=memory_utilization,
                memory_status=memory_status,
                temperature=temperature,
                power_used=power_used,
            ),
        )

    reported_missing: set[str] = set()
    for dev in devices:
        if (
            dev.uuid
            and dev.uuid not in queried_uuids
            and dev.uuid not in reported_missing
        ):
            reported_missing.add(dev.uuid)
            usages.append(
                Device(
                    uuid=dev.uuid,
                    memory_status=DeviceMemoryStatusEnum.UNHEALTHY,
                ),
            )

    return usages
