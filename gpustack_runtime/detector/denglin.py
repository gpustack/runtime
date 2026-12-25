from __future__ import annotations as __future_annotations__

import contextlib
import logging
import os
import re
from functools import lru_cache
from typing import Any

from .. import envs
from ..logging import debug_log_exception
from . import pydlml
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

_PCI_VENDOR_ID = "0x1e27"
_PCI_CLASS_PREFIX = "0x0b"


class DenglinDetector(Detector):
    """
    Detect Denglin GPUs through DLML.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check whether DLML is available and Denglin detection is enabled.

        Returns:
            True if Denglin detection can run, False otherwise.

        """
        if envs.GPUSTACK_RUNTIME_DETECT.lower() not in ("auto", "denglin"):
            logger.debug("Denglin detection is disabled by environment variable")
            return False
        if (
            not DenglinDetector.detect_pci_devices()
            and not envs.GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK
        ):
            logger.debug("No Denglin PCI devices found")
            return False
        try:
            pydlml.nvmlInit()
        except Exception:
            debug_log_exception(logger, "Failed to initialize DLML")
            return False
        return True

    @staticmethod
    @lru_cache(maxsize=1)
    def detect_pci_devices() -> dict[str, PCIDevice]:
        """
        List Denglin co-processors on the PCI bus, by address.

        Returns:
            The PCI devices, empty if there is none.

        """
        pci_devs = get_pci_devices(
            vendor=_PCI_VENDOR_ID,
            class_prefix=_PCI_CLASS_PREFIX,
        )
        return {dev.address: dev for dev in pci_devs}

    def __init__(self):
        super().__init__(ManufacturerEnum.DENGLIN)

    def detect_info(self) -> Devices | None:
        """
        Detect Denglin GPU inventory without usage metrics.

        Returns:
            A list of detected devices, or None if Denglin is not supported.

        """
        if not self.is_supported():
            return None
        return _detect_devices(include_usage=False)

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Refresh Denglin GPU usage, merged into the given devices in place.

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
            pydlml.nvmlInit()
            return merge_devices_usage(devices, _query_usages())
        except pydlml.DLMLError:
            debug_log_exception(logger, "Failed to fetch Denglin device usage")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process Denglin device usage")
            raise

    def _detect_combined(self) -> Devices | None:
        """
        Detect inventory and usage through one DLML device enumeration.

        Returns:
            A list of detected devices, or None if Denglin is not supported.

        """
        if not self.is_supported():
            return None
        return _detect_devices(include_usage=True)

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get NUMA and CPU affinities for Denglin GPUs.

        Args:
            devices: The devices to describe, detected if None.

        Returns:
            The topology, or None if Denglin is not supported.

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


def _visible_device_indexes() -> list[int] | None:
    """
    Return the device indexes selected by DENGLIN_DEVICES.

    Cluster schedulers can translate their own allocation to DENGLIN_DEVICES in
    the job wrapper. CUDA_VISIBLE_DEVICES is left to inference backends.

    Returns:
        Indexes in visibility order, or None when all are visible.

    """
    value = os.environ.get("DENGLIN_DEVICES")
    if value is None:
        return None
    value = value.strip()
    if value.lower() == "all":
        return None
    if value in ("", "-1"):
        return []

    indexes: list[int] = []
    seen: set[int] = set()
    for raw_part in value.split(","):
        part = raw_part.strip()
        if re.fullmatch(r"\d+", part):
            part_indexes = [int(part)]
        elif match := re.fullmatch(r"(\d+)-(\d+)", part):
            lower, upper = (int(index) for index in match.groups())
            if lower > upper:
                msg = (
                    f"Invalid Denglin device visibility {value!r}: "
                    "range start exceeds range end"
                )
                raise RuntimeError(msg)
            part_indexes = list(range(lower, upper + 1))
        else:
            msg = (
                f"Invalid Denglin device visibility {value!r}: "
                "expected comma-separated indexes or ranges"
            )
            raise RuntimeError(msg)
        for index in part_indexes:
            if index not in seen:
                indexes.append(index)
                seen.add(index)
    return indexes


def _detect_devices(include_usage: bool) -> Devices:
    """
    Query DLML and filter the inventory by physical device index.

    DLML minor numbers provide physical device indexes before visibility
    filtering. The result never infers an order mapping.
    """
    visible = _visible_device_indexes()
    if visible == []:
        return []

    try:
        pydlml.nvmlInit()
        devices = _query_devices(include_usage=include_usage)
    except pydlml.DLMLError:
        debug_log_exception(logger, "Failed to fetch Denglin devices")
        raise
    except Exception:
        debug_log_exception(logger, "Failed to process Denglin devices")
        raise

    if visible is None:
        return devices
    return _filter_devices(devices, visible)


_TRAILING_NUMERIC_SUFFIX = re.compile(r"-[0-9]+$")
_TRAILING_MULTI_CHIP_BOARD_SUFFIX = re.compile(r"\s+(?:DUAL|QUAD)$", re.IGNORECASE)


def _normalize_device_name(raw_name: str) -> tuple[str, str | None]:
    """Return the scheduling name and the chip suffix removed from it."""
    name = raw_name.strip()
    if not name:
        return "", None

    chip_suffix = None
    match = _TRAILING_NUMERIC_SUFFIX.search(name)
    if match:
        trimmed = _TRAILING_NUMERIC_SUFFIX.sub("", name).strip()
        if trimmed:
            name = trimmed
            chip_suffix = match.group(0)
    trimmed = _TRAILING_MULTI_CHIP_BOARD_SUFFIX.sub("", name).strip()
    if trimmed:
        name = trimmed
    return name, chip_suffix


def _query_devices(include_usage: bool) -> Devices:
    """Query device identity and, when requested, current usage through DLML."""
    driver_version = pydlml.nvmlSystemGetDriverVersion()
    records: list[tuple[Any, Device]] = []
    seen_indexes: set[int] = set()
    seen_uuids: set[str] = set()

    for dev_idx in range(pydlml.nvmlDeviceGetCount()):
        try:
            handle = pydlml.nvmlDeviceGetHandleByIndex(dev_idx)
            raw_name = pydlml.nvmlDeviceGetName(handle)
            name, chip_suffix = _normalize_device_name(raw_name)
            uuid = pydlml.nvmlDeviceGetUUID(handle)
            pci = pydlml.nvmlDeviceGetPciInfo(handle)
            memory = pydlml.nvmlDeviceGetMemoryInfo(handle)
            if include_usage:
                utilization = pydlml.nvmlDeviceGetUtilizationRates(handle)
        except pydlml.DLMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Denglin device %d, skipping it: %s",
                dev_idx,
                e,
            )
            continue
        memory_total = byte_to_mebibyte(memory.total)
        if not name or not uuid or memory_total <= 0:
            logger.debug(
                "Skipping Denglin device %d: invalid name, UUID, or memory total",
                dev_idx,
            )
            continue
        if dev_idx in seen_indexes or uuid in seen_uuids:
            msg = f"Duplicate DLML device identity at enumeration index {dev_idx}"
            raise RuntimeError(msg)
        seen_indexes.add(dev_idx)
        seen_uuids.add(uuid)

        bdf = _normalize_bdf_for_sysfs(_decode(pci.busId))
        appendix = {
            "card_id": dev_idx,
            "bdf": bdf,
        }
        if raw_name != name:
            appendix["raw_name"] = raw_name
        if chip_suffix is not None:
            appendix["chip_suffix"] = chip_suffix
        with contextlib.suppress(pydlml.DLMLError):
            appendix["board_id"] = pydlml.nvmlDeviceGetBoardId(handle)
        numa = get_numa_node_by_bdf(bdf)
        if numa:
            appendix["numa"] = numa

        power = None
        if envs.GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS:
            with contextlib.suppress(pydlml.DLMLError):
                power = _milliwatts_to_watts(
                    pydlml.nvmlDeviceGetPowerManagementDefaultLimit(handle),
                )

        memory_used = max(0, byte_to_mebibyte(memory.used)) if include_usage else 0
        cores_utilization = 0
        temperature = None
        power_used = None
        if include_usage:
            cores_utilization = max(0, utilization.gpu)
            if envs.GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS:
                with contextlib.suppress(pydlml.DLMLError):
                    temperature = pydlml.nvmlDeviceGetTemperature(
                        handle,
                        pydlml.NVML_TEMPERATURE_GPU,
                    )
                with contextlib.suppress(pydlml.DLMLError):
                    power_used = _milliwatts_to_watts(
                        pydlml.nvmlDeviceGetPowerUsage(handle),
                    )

        records.append(
            (
                handle,
                Device(
                    manufacturer=ManufacturerEnum.DENGLIN,
                    index=dev_idx,
                    name=name,
                    uuid=uuid,
                    driver_version=driver_version,
                    memory=memory_total,
                    memory_status=DeviceMemoryStatusEnum.HEALTHY,
                    memory_used=memory_used,
                    cores_utilization=cores_utilization,
                    memory_utilization=(
                        get_utilization(memory_used, memory_total)
                        if include_usage
                        else 0
                    ),
                    temperature=temperature,
                    power=power,
                    power_used=power_used,
                    appendix=appendix,
                ),
            ),
        )

    return sorted(_restore_minor_numbers(records), key=lambda dev: dev.index)


def _restore_minor_numbers(records: list[tuple[Any, Device]]) -> Devices:
    """Replace enumeration indexes with physical DLML minor numbers."""
    minor_records: list[tuple[Device, int]] = []
    for handle, dev in records:
        try:
            minor_number = pydlml.nvmlDeviceGetMinorNumber(handle)
        except pydlml.DLMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query the DLML physical minor number for device %d, "
                "skipping it: %s",
                dev.index,
                e,
            )
            continue
        minor_records.append((dev, minor_number))
    if len({minor for _, minor in minor_records}) != len(minor_records):
        msg = "Duplicate DLML physical minor numbers"
        raise RuntimeError(msg)
    for dev, minor_number in minor_records:
        dev.index = minor_number
        dev.appendix["card_id"] = minor_number
    return [dev for dev, _ in minor_records]


def _is_unqueryable_device_error(error: pydlml.DLMLError) -> bool:
    """Return whether a DLML error is limited to one device."""
    return error.value in (
        pydlml.NVML_ERROR_GPU_IS_LOST,
        pydlml.NVML_ERROR_UNKNOWN,
        pydlml.NVML_ERROR_RESET_REQUIRED,
        pydlml.NVML_ERROR_INSUFFICIENT_POWER,
        pydlml.NVML_ERROR_IRQ_ISSUE,
    )


def _query_usages() -> Devices:
    """Query current usage without repeating identity or visibility processing."""
    usages: Devices = []
    seen_uuids: set[str] = set()
    for dev_idx in range(pydlml.nvmlDeviceGetCount()):
        try:
            handle = pydlml.nvmlDeviceGetHandleByIndex(dev_idx)
            uuid = pydlml.nvmlDeviceGetUUID(handle)
            memory = pydlml.nvmlDeviceGetMemoryInfo(handle)
            utilization = pydlml.nvmlDeviceGetUtilizationRates(handle)
        except pydlml.DLMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Denglin device %d usage, skipping it: %s",
                dev_idx,
                e,
            )
            continue
        if uuid in seen_uuids:
            msg = f"Duplicate DLML device UUID at enumeration index {dev_idx}"
            raise RuntimeError(msg)
        seen_uuids.add(uuid)

        memory_total = byte_to_mebibyte(memory.total)
        memory_used = max(0, byte_to_mebibyte(memory.used))
        temperature = None
        power_used = None
        if envs.GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS:
            with contextlib.suppress(pydlml.DLMLError):
                temperature = pydlml.nvmlDeviceGetTemperature(
                    handle,
                    pydlml.NVML_TEMPERATURE_GPU,
                )
            with contextlib.suppress(pydlml.DLMLError):
                power_used = _milliwatts_to_watts(
                    pydlml.nvmlDeviceGetPowerUsage(handle),
                )
        usages.append(
            Device(
                uuid=uuid,
                memory=memory_total,
                memory_status=DeviceMemoryStatusEnum.HEALTHY,
                memory_used=memory_used,
                cores_utilization=max(0, utilization.gpu),
                memory_utilization=get_utilization(memory_used, memory_total),
                temperature=temperature,
                power_used=power_used,
            ),
        )
    return usages


def _filter_devices(devices: Devices, visible: list[int]) -> Devices:
    """Return devices in visibility order and report unavailable indexes."""
    devices_by_index = {dev.index: dev for dev in devices}
    filtered = [
        devices_by_index[index] for index in visible if index in devices_by_index
    ]
    missing = [index for index in visible if index not in devices_by_index]
    if len(filtered) != len(devices):
        logger.debug(
            "Denglin visibility filter excluded %d device(s) "
            "outside the requested indexes",
            len(devices) - len(filtered),
        )
    if missing:
        logger.warning(
            "Denglin device indexes requested but unavailable from DLML: %s",
            missing,
        )
    return filtered


def _decode(value: str | bytes) -> str:
    return value.decode() if isinstance(value, bytes) else value


def _normalize_bdf_for_sysfs(bdf: str) -> str:
    """
    Convert a DLML PCI address to the format used by Linux sysfs.
    """
    parts = bdf.lower().split(":")
    if len(parts) == 2:
        return f"0000:{parts[0]}:{parts[1]}"
    if len(parts) != 3:
        return bdf.lower()
    try:
        domain = f"{int(parts[0], 16):04x}"
    except ValueError:
        return bdf.lower()
    return f"{domain}:{parts[1]}:{parts[2]}"


def _milliwatts_to_watts(value: int) -> int | float:
    return max(0, value) / 1000
