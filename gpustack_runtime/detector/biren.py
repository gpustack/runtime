from __future__ import annotations as __future_annotations__

import contextlib
import logging
import re
from functools import lru_cache
from typing import Any

from .. import envs
from ..logging import debug_log_exception
from . import pybrml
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

_PCI_VENDOR_ID = "0x1ee0"
_LEADING_VENDOR_PREFIX = re.compile(r"^(?:birentech|biren)[\s_-]+", re.IGNORECASE)
_UINT32_NOT_AVAILABLE = 0xFFFFFFFF
_UNQUERYABLE_DEVICE_ERRORS = (
    pybrml.BRML_ERROR_TIMEOUT,
    pybrml.BRML_ERROR_FILE_ERROR,
    pybrml.BRML_ERROR_INTERRUPT,
    pybrml.BRML_ERROR_BUSY,
    pybrml.BRML_ERROR_IN_USE,
    pybrml.BRML_ERROR_UNKNOWN,
)


class BirenDetector(Detector):
    """
    Detect Biren GPUs through BRML.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check whether BRML is available and Biren detection is enabled.

        Returns:
            True if Biren detection can run, False otherwise.

        """
        if envs.GPUSTACK_RUNTIME_DETECT.lower() not in ("auto", "biren"):
            logger.debug("Biren detection is disabled by environment variable")
            return False
        if (
            not BirenDetector.detect_pci_devices()
            and not envs.GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK
        ):
            logger.debug("No Biren PCI devices found")
            return False
        try:
            pybrml.brmlInit()
        except Exception:
            debug_log_exception(logger, "Failed to initialize BRML")
            return False
        return True

    @staticmethod
    @lru_cache(maxsize=1)
    def detect_pci_devices() -> dict[str, PCIDevice]:
        """
        List Biren GPUs on the PCI bus, keyed by PCI address.

        Returns:
            The PCI devices, empty if none are found.

        """
        pci_devs = get_pci_devices(vendor=_PCI_VENDOR_ID)
        return {dev.address: dev for dev in pci_devs}

    def __init__(self):
        super().__init__(ManufacturerEnum.BIREN)

    def detect_info(self) -> Devices | None:
        """
        Detect Biren GPU inventory without usage metrics.

        Returns:
            A list of detected devices, or None if Biren is not supported.

        """
        if not self.is_supported():
            return None
        return _detect_devices(include_usage=False)

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Refresh Biren GPU usage, merged into the given devices in place.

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
            pybrml.brmlInit()
            return merge_devices_usage(devices, _query_usages(devices))
        except pybrml.BRMLError:
            debug_log_exception(logger, "Failed to fetch Biren device usage")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process Biren device usage")
            raise

    def _detect_combined(self) -> Devices | None:
        """
        Detect inventory and usage through one BRML device enumeration.

        Returns:
            A list of detected devices, or None if Biren is not supported.

        """
        if not self.is_supported():
            return None
        return _detect_devices(include_usage=True)

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get PCIe, NUMA, and CPU topology for Biren GPUs via sysfs.

        Args:
            devices:
                The devices to describe, detected if None.

        Returns:
            The topology, or None if Biren is not supported.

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

        bdfs = [normalize_pci_bdf((dev.appendix or {}).get("bdf")) for dev in devices]
        pci_devices = _load_pci_devices_by_bdf([bdf for bdf in bdfs if bdf])

        for i, dev in enumerate(devices):
            appendix = dev.appendix or {}
            bdf = bdfs[i]
            ret.devices_numa_affinities[i] = appendix.get("numa") or ""
            ret.devices_cpu_affinities[i] = map_numa_node_to_cpu_affinity(
                ret.devices_numa_affinities[i],
            )
            ret.appendices[i] = {
                "index": dev.index,
                "bdf": bdf,
                "uuid": dev.uuid,
                "name": dev.name,
            }

        for i in range(devices_count):
            for j in range(i + 1, devices_count):
                dist = get_pci_device_distance(
                    bdfs[i],
                    bdfs[j],
                    pci_devices=pci_devices,
                )
                ret.devices_distances[i][j] = dist
                ret.devices_distances[j][i] = dist

        return ret


def _detect_devices(include_usage: bool) -> Devices:
    """
    Query BRML and return sorted Biren devices.
    """
    try:
        pybrml.brmlInit()
        return _query_devices(include_usage=include_usage)
    except pybrml.BRMLError:
        debug_log_exception(logger, "Failed to fetch Biren devices")
        raise
    except Exception:
        debug_log_exception(logger, "Failed to process Biren devices")
        raise


def _query_devices(include_usage: bool) -> Devices:
    """
    Enumerate Biren devices and optionally include live usage metrics.
    """
    driver_version: str | None = None
    with contextlib.suppress(pybrml.BRMLError):
        driver_version = (
            _decode_str(pybrml.brmlSystemGetDriverVersion()).strip() or None
        )

    records: list[tuple[str, int, str, Device]] = []
    seen_uuids: set[str] = set()
    seen_node_ids: set[int] = set()

    for dev_idx in range(pybrml.brmlDeviceGetCount()):
        try:
            handle = pybrml.brmlDeviceGetHandleByIndex(dev_idx)
            gpu_info = pybrml.brmlDeviceGetGpuInfo(handle)
            uuid = _decode_str(pybrml.brmlDeviceGetUUID(handle)).strip()
            pci_info = pybrml.brmlDeviceGetPciInfo(handle)
            memory = pybrml.brmlDeviceGetMemoryInfo(handle)
            node_id = pybrml.brmlDeviceGetNodeId(handle)
            utilization = (
                pybrml.brmlDeviceGetUtilizationRates(handle) if include_usage else None
            )
        except pybrml.BRMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Biren device %d, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        name = _normalize_device_name(gpu_info.name)
        memory_total = byte_to_mebibyte(memory.total)
        if not name or not uuid or memory_total <= 0:
            logger.debug(
                "Skipping Biren device %d: invalid name, UUID, or memory total",
                dev_idx,
            )
            continue

        if uuid in seen_uuids:
            msg = f"Duplicate BRML device UUID {uuid!r} at enumeration index {dev_idx}"
            raise RuntimeError(msg)
        if node_id in seen_node_ids:
            msg = (
                f"Duplicate BRML device node ID {node_id} at enumeration index "
                f"{dev_idx}"
            )
            raise RuntimeError(msg)
        seen_uuids.add(uuid)
        seen_node_ids.add(node_id)

        bdf = normalize_pci_bdf(pci_info.busId) or ""
        appendix: dict[str, Any] = {
            "node_id": node_id,
            "bdf": bdf,
        }
        numa = get_numa_node_by_bdf(bdf)
        if numa:
            appendix["numa"] = numa

        memory_status = _get_memory_status(handle)

        memory_used = 0
        memory_utilization = 0.0
        cores_utilization = 0
        temperature = None
        power_used = None
        if include_usage and utilization is not None:
            memory_used = max(0, byte_to_mebibyte(memory.used))
            memory_utilization = get_utilization(memory_used, memory_total)
            cores_utilization = _normalize_utilization(utilization.gpu)
            temperature = _query_temperature(handle)
            power_used = _query_power_used(handle)

        device = Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=node_id,
            name=name,
            uuid=uuid,
            driver_version=driver_version,
            memory=memory_total,
            memory_status=memory_status,
            memory_used=memory_used,
            cores_utilization=cores_utilization,
            memory_utilization=memory_utilization,
            temperature=temperature,
            power_used=power_used,
            appendix=appendix,
        )
        records.append((bdf, node_id, uuid, device))

    records.sort(key=lambda item: (item[0], item[1], item[2]))
    devices: Devices = []
    for pos, (_, node_id, _, device) in enumerate(records):
        device.index = (
            node_id if envs.GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY else pos
        )
        devices.append(device)
    return devices


def _query_usages(devices: Devices | None = None) -> Devices:
    """
    Query current usage and health for Biren devices without full identity build.

    Any previously detected UUID missing from the current pass (due to an
    unqueryable card error or disappeared handle) is explicitly reported as
    UNHEALTHY so it never retains a stale cached HEALTHY status.
    """
    usages: Devices = []
    seen_uuids: set[str] = set()
    queried_uuids: set[str] = set()

    for dev_idx in range(pybrml.brmlDeviceGetCount()):
        try:
            handle = pybrml.brmlDeviceGetHandleByIndex(dev_idx)
            uuid = _decode_str(pybrml.brmlDeviceGetUUID(handle)).strip()
            memory = pybrml.brmlDeviceGetMemoryInfo(handle)
            utilization = pybrml.brmlDeviceGetUtilizationRates(handle)
        except pybrml.BRMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Biren device %d usage, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        memory_total = byte_to_mebibyte(memory.total)
        if not uuid or memory_total <= 0:
            continue
        if uuid in seen_uuids:
            msg = f"Duplicate BRML device UUID {uuid!r} at enumeration index {dev_idx}"
            raise RuntimeError(msg)
        seen_uuids.add(uuid)

        memory_used = max(0, byte_to_mebibyte(memory.used))
        queried_uuids.add(uuid)
        usages.append(
            Device(
                uuid=uuid,
                memory=memory_total,
                memory_status=_get_memory_status(handle),
                memory_used=memory_used,
                cores_utilization=_normalize_utilization(utilization.gpu),
                memory_utilization=get_utilization(memory_used, memory_total),
                temperature=_query_temperature(handle),
                power_used=_query_power_used(handle),
            ),
        )

    reported_missing: set[str] = set()
    for dev in devices or []:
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


def _get_memory_status(handle: Any) -> DeviceMemoryStatusEnum:
    """
    Determine device health status when health checking is enabled.
    """
    if envs.GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK:
        return DeviceMemoryStatusEnum.HEALTHY

    with contextlib.suppress(pybrml.BRMLError):
        status = pybrml.brmlDeviceGetHealthStatus(handle)
        if status in (
            pybrml.BRML_HEALTH_STATUS_CRITICAL_WARNING,
            pybrml.BRML_HEALTH_STATUS_ERROR,
        ):
            return DeviceMemoryStatusEnum.UNHEALTHY

    return DeviceMemoryStatusEnum.HEALTHY


def _query_temperature(handle: Any) -> int | None:
    """
    Read GPU temperature in Celsius, returning None when unavailable.
    """
    with contextlib.suppress(pybrml.BRMLError):
        temp = pybrml.brmlDeviceGetTemperature(
            handle,
            pybrml.BRML_TEMPERATURE_GPU,
        )
        if not _is_not_available(temp):
            return temp
    return None


def _query_power_used(handle: Any) -> float | None:
    """
    Read GPU power usage in Watts from milliwatts, returning None when unavailable.
    """
    with contextlib.suppress(pybrml.BRMLError):
        power_mw = pybrml.brmlDeviceGetPowerUsage(handle)
        if not _is_not_available(power_mw):
            return max(0, power_mw) / 1000
    return None


def _normalize_utilization(value: int | None) -> int:
    """
    Clamp GPU core utilization percentage to 0..100, treating sentinels as 0.
    """
    if _is_not_available(value):
        return 0
    return max(0, min(100, value))


def _is_not_available(value: int | None) -> bool:
    return value is None or value in (
        pybrml.BRML_VALUE_NOT_AVAILABLE,
        _UINT32_NOT_AVAILABLE,
    )


def _is_unqueryable_device_error(error: pybrml.BRMLError) -> bool:
    return error.value in _UNQUERYABLE_DEVICE_ERRORS


def _decode_str(value: str | bytes) -> str:
    if isinstance(value, bytes):
        return value.split(b"\x00", 1)[0].decode("utf-8", errors="replace")
    return str(value)


def _normalize_device_name(raw: str | bytes) -> str:
    """
    Strip leading Biren brand prefixes while preserving a non-empty model name.
    """
    name = _decode_str(raw).strip()
    if not name:
        return ""
    while True:
        trimmed = _LEADING_VENDOR_PREFIX.sub("", name).strip()
        if not trimmed or trimmed == name:
            break
        name = trimmed
    return name
