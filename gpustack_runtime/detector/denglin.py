from __future__ import annotations as __future_annotations__

import csv
import io
import logging
import math
import os
import re
import subprocess
from functools import lru_cache

from .. import envs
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
    get_numa_node_by_bdf,
    get_pci_devices,
    get_utilization,
    map_numa_node_to_cpu_affinity,
    support_command,
)

logger = logging.getLogger(__name__)

_PCI_VENDOR_ID = "0x1e27"
_PCI_CLASS_PREFIX = "0x0b"
_DLSMI_QUERY_FIELDS = (
    "index",
    "name",
    "uuid",
    "driver_version",
    "pci.bus_id",
    "memory.total",
    "memory.used",
    "utilization.gpu",
)
_DLSMI_OPTIONAL_FIELDS = (
    "temperature.gpu",
    "power.limit",
    "power.draw",
)
_DLSMI_TIMEOUT_SECONDS = 15
_DLSMI_OPTIONAL_TIMEOUT_SECONDS = 8


class DenglinDetector(Detector):
    """
    Detect Denglin GPUs through DL-SMI.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check whether DL-SMI is available and Denglin detection is enabled.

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
        return support_command("dlsmi")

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
        return merge_devices_usage(devices, _query_devices(include_usage=True))

    def _detect_combined(self) -> Devices | None:
        """
        Detect inventory and usage through one DL-SMI query.

        DL-SMI returns identity and usage fields in the same table, so querying
        them separately would execute the command twice on a cold detection.

        Returns:
            A list of detected devices, or None if Denglin is not supported.

        """
        if not self.is_supported():
            return None
        return _detect_devices(include_usage=True)

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get NUMA and CPU affinities for Denglin GPUs.

        DL-SMI does not provide device-to-device distances through this query.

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


def _query_dlsmi() -> str:
    """
    Query device identity and usage fields in one DL-SMI call.

    Returns:
        DL-SMI CSV output without units or a header.

    Raises:
        RuntimeError: If DL-SMI fails, times out, or returns invalid output.

    """
    command = [
        "dlsmi",
        f"--query-gpu={','.join(_DLSMI_QUERY_FIELDS)}",
        "--format=csv,noheader,nounits",
    ]
    try:
        result = subprocess.run(  # noqa: S603
            command,
            capture_output=True,
            check=False,
            text=True,
            encoding="utf-8",
            timeout=_DLSMI_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError) as e:
        msg = "Failed to execute dlsmi"
        raise RuntimeError(msg) from e
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip()
        msg = f"dlsmi exited with status {result.returncode}: {detail}"
        raise RuntimeError(msg)
    return result.stdout


def _query_dlsmi_optional(
    include_usage: bool = True,
) -> dict[int, dict[str, int | float | None]]:
    """
    Query optional metrics keyed by device index.

    Temperature and power queries can take several seconds on some DL-SMI
    versions. A failed optional query returns an empty mapping.

    Args:
        include_usage: Whether to query temperature and current power as well.

    Returns:
        Per-device temperature and power metrics.

    """
    fields = _DLSMI_OPTIONAL_FIELDS if include_usage else ("power.limit",)
    command = [
        "dlsmi",
        f"--query-gpu={','.join(('index', *fields))}",
        "--format=csv,noheader,nounits",
    ]
    try:
        result = subprocess.run(  # noqa: S603
            command,
            capture_output=True,
            check=False,
            text=True,
            encoding="utf-8",
            timeout=_DLSMI_OPTIONAL_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError) as e:
        logger.debug("Optional DL-SMI metrics are unavailable: %s", e)
        return {}
    if result.returncode != 0:
        logger.debug(
            "Optional DL-SMI metrics query exited with status %d",
            result.returncode,
        )
        return {}

    metrics: dict[int, dict[str, int | float | None]] = {}
    for row in csv.reader(io.StringIO(result.stdout), skipinitialspace=True):
        if not row or all(not value.strip() for value in row):
            continue
        if len(row) != len(fields) + 1:
            continue
        values = [value.strip() for value in row]
        index = _as_int(values[0], -1)
        if index < 0:
            continue
        if include_usage:
            metrics[index] = {
                "temperature": _as_optional_number(values[1]),
                "power": _as_optional_nonnegative_number(values[2]),
                "power_used": _as_optional_nonnegative_number(values[3]),
            }
        else:
            metrics[index] = {
                "power": _as_optional_nonnegative_number(values[1]),
            }
    return metrics


def _query_dlsmi_minor_number(index: int) -> int | None:
    """
    Query a device's physical minor number through the detailed DL-SMI output.

    The CSV query does not expose this field. A failed query returns None.
    """
    command = ["dlsmi", "-q", "-i", str(index)]
    try:
        result = subprocess.run(  # noqa: S603
            command,
            capture_output=True,
            check=False,
            text=True,
            encoding="utf-8",
            timeout=_DLSMI_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError) as e:
        logger.debug("Failed to query DL-SMI minor number for device %d: %s", index, e)
        return None
    if result.returncode != 0:
        logger.debug(
            "DL-SMI minor number query for device %d exited with status %d",
            index,
            result.returncode,
        )
        return None
    match = re.search(r"^\s*Minor Number\s*:\s*(\d+)\s*$", result.stdout, re.MULTILINE)
    return int(match.group(1)) if match else None


def _restore_minor_numbers(devices: Devices) -> Devices:
    """
    Replace container-local indexes with physical minor numbers when available.

    The replacements are applied only after every device has a distinct minor
    number. Otherwise the original DL-SMI inventory is left unchanged.
    """
    minor_numbers: list[int] = []
    for dev in devices:
        minor_number = _query_dlsmi_minor_number(dev.index)
        if minor_number is None:
            return devices
        minor_numbers.append(minor_number)
    if len(set(minor_numbers)) != len(minor_numbers):
        msg = "Duplicate DL-SMI physical minor numbers"
        raise RuntimeError(msg)
    for dev, minor_number in zip(devices, minor_numbers, strict=True):
        dev.index = minor_number
        dev.appendix["card_id"] = minor_number
    return devices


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


def _query_devices(include_usage: bool) -> Devices:
    """
    Query and parse the currently visible DL-SMI inventory without filtering it.
    """
    devices = _parse_dlsmi(_query_dlsmi(), include_usage=include_usage)
    if envs.GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS:
        optional = _query_dlsmi_optional(include_usage=include_usage)
        for dev in devices:
            metrics = optional.get(dev.index)
            if metrics:
                dev.power = metrics["power"]
                if include_usage:
                    dev.temperature = metrics["temperature"]
                    dev.power_used = metrics["power_used"]
    return devices


def _detect_devices(include_usage: bool) -> Devices:
    """
    Execute DL-SMI and filter the host inventory by physical device index.

    Device indexes and appendix card IDs come from DL-SMI. When a visibility
    filter is set, detailed queries supply the physical minor numbers before
    filtering. The result never infers an order mapping.

    Args:
        include_usage: Whether to include memory and utilization metrics.

    Returns:
        The detected devices in visibility order.

    """
    visible = _visible_device_indexes()
    if visible == []:
        return []

    devices = _query_devices(include_usage=include_usage)
    if visible is None:
        return devices

    devices = _restore_minor_numbers(devices)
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
            "Denglin device indexes requested but unavailable from DL-SMI: %s",
            missing,
        )
    return filtered


def _parse_dlsmi(output: str, include_usage: bool) -> Devices:
    """
    Parse DL-SMI CSV output.

    Args:
        output: CSV rows matching _DLSMI_QUERY_FIELDS.
        include_usage: Whether to include memory and utilization metrics.

    Returns:
        Parsed devices ordered by physical index.

    Raises:
        RuntimeError: If the table structure is invalid or identities are duplicated.

    """
    devices: Devices = []
    seen_indexes: set[int] = set()
    seen_uuids: set[str] = set()
    for line_number, row in enumerate(
        csv.reader(io.StringIO(output), skipinitialspace=True),
        start=1,
    ):
        if not row or all(not value.strip() for value in row):
            continue
        if len(row) != len(_DLSMI_QUERY_FIELDS):
            msg = (
                f"Unexpected dlsmi column count on row {line_number}: "
                f"expected {len(_DLSMI_QUERY_FIELDS)}, got {len(row)}"
            )
            raise RuntimeError(msg)
        values = [value.strip() for value in row]
        index = _as_int(values[0], -1)
        name = values[1]
        uuid = values[2]
        memory_total = _as_int(values[5], 0)
        if index < 0 or not name or not uuid or memory_total <= 0:
            logger.debug(
                "Skipping Denglin device on row %d: "
                "invalid index, name, UUID, or memory total",
                line_number,
            )
            continue
        if index in seen_indexes or uuid in seen_uuids:
            msg = f"Duplicate dlsmi device identity on row {line_number}"
            raise RuntimeError(msg)
        seen_indexes.add(index)
        seen_uuids.add(uuid)

        bdf = _normalize_bdf_for_sysfs(values[4])
        appendix = {
            "card_id": index,
            "bdf": bdf,
        }
        numa = get_numa_node_by_bdf(bdf)
        if numa:
            appendix["numa"] = numa
        memory_used = max(0, _as_int(values[6], 0)) if include_usage else 0
        devices.append(
            Device(
                manufacturer=ManufacturerEnum.DENGLIN,
                index=index,
                name=name,
                uuid=uuid,
                driver_version=values[3] or None,
                memory=memory_total,
                memory_status=DeviceMemoryStatusEnum.HEALTHY,
                memory_used=memory_used,
                cores_utilization=(
                    _as_nonnegative_number(values[7]) if include_usage else 0
                ),
                memory_utilization=(
                    get_utilization(memory_used, memory_total) if include_usage else 0
                ),
                appendix=appendix,
            ),
        )
    return sorted(devices, key=lambda dev: dev.index)


def _normalize_bdf_for_sysfs(bdf: str) -> str:
    """
    Convert a DL-SMI PCI address to the format used by Linux sysfs.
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


def _as_int(value: str, default: int) -> int:
    """
    Convert a DL-SMI value to int without accepting fractional input.
    """
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_nonnegative_number(value: str) -> int | float:
    """
    Convert a numeric DL-SMI value, using zero for unavailable or negative metrics.
    """
    number = _as_optional_nonnegative_number(value)
    return 0 if number is None else number


def _as_optional_nonnegative_number(value: str) -> int | float | None:
    """
    Convert a numeric DL-SMI value and clamp negative metrics to zero.
    """
    number = _as_optional_number(value)
    return None if number is None else max(0, number)


def _as_optional_number(value: str) -> int | float | None:
    """
    Convert a numeric DL-SMI value, preserving unavailable metrics as None.
    """
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return int(number) if number.is_integer() else number
