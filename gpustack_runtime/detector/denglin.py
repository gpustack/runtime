from __future__ import annotations as __future_annotations__

import csv
import logging
import os
import subprocess
from functools import lru_cache

from .. import envs
from .__types__ import (
    Detector,
    Device,
    DeviceMemoryStatusEnum,
    Devices,
    ManufacturerEnum,
    merge_devices_usage,
)
from .__utils__ import (
    get_numa_node_by_bdf,
    str_range_to_list,
    support_command,
)

logger = logging.getLogger(__name__)

_DLSMI_QUERY_FIELDS = (
    "index",
    "name",
    "uuid",
    "driver_version",
    "pci.bus_id",
    "memory.total",
    "memory.used",
    "utilization.gpu",
    "utilization.memory",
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
        return support_command("dlsmi")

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
            devices = self.detect_info()
        if not devices:
            return devices
        return merge_devices_usage(devices, _detect_devices(include_usage=True))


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
    except (OSError, subprocess.SubprocessError) as e:
        msg = "Failed to execute dlsmi"
        raise RuntimeError(msg) from e
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip()
        msg = f"dlsmi exited with status {result.returncode}: {detail}"
        raise RuntimeError(msg)
    return result.stdout


def _query_dlsmi_optional() -> dict[int, dict[str, int | float | None]]:
    """
    Query optional metrics keyed by device index.

    Temperature and power queries can take several seconds on some DL-SMI
    versions. A failed optional query returns an empty mapping.

    Returns:
        Per-device temperature and power metrics.

    """
    command = [
        "dlsmi",
        f"--query-gpu={','.join(('index', *_DLSMI_OPTIONAL_FIELDS))}",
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
    except (OSError, subprocess.SubprocessError) as e:
        logger.debug("Optional DL-SMI metrics are unavailable: %s", e)
        return {}
    if result.returncode != 0:
        logger.debug(
            "Optional DL-SMI metrics query exited with status %d",
            result.returncode,
        )
        return {}

    metrics: dict[int, dict[str, int | float | None]] = {}
    for row in csv.reader(result.stdout.splitlines(), skipinitialspace=True):
        if not row or all(not value.strip() for value in row):
            continue
        if len(row) != len(_DLSMI_OPTIONAL_FIELDS) + 1:
            continue
        values = [value.strip() for value in row]
        index = _as_int(values[0], -1)
        if index < 0:
            continue
        metrics[index] = {
            "temperature": _as_optional_number(values[1]),
            "power": _as_optional_number(values[2]),
            "power_used": _as_optional_number(values[3]),
        }
    return metrics


def _visible_device_indexes() -> list[int] | None:
    """
    Return the physical device indexes available to the current process.

    Slurm's job GPU list addresses host devices, while CUDA_VISIBLE_DEVICES can
    be job-local. DENGLIN_DEVICES uses host indexes, matching dlrt.

    Returns:
        Physical indexes in visibility order, or None when all are visible.

    """
    if os.environ.get("SLURM_JOB_ID"):
        value = os.environ.get("SLURM_JOB_GPUS")
        if not value:
            msg = "SLURM_JOB_GPUS is required when running under Slurm"
            raise RuntimeError(msg)
    else:
        value = os.environ.get("DENGLIN_DEVICES")
        if value is None or value == "all":
            value = os.environ.get("CUDA_VISIBLE_DEVICES")

    if value is None or value == "all":
        return None
    indexes: list[int] = []
    seen: set[int] = set()
    for part in value.split(","):
        for index in str_range_to_list(part):
            if index not in seen:
                indexes.append(index)
                seen.add(index)
    if not indexes:
        msg = f"No valid Denglin device indexes in {value!r}"
        raise RuntimeError(msg)
    return indexes


def _detect_devices(include_usage: bool) -> Devices:
    """
    Execute DL-SMI and parse the devices visible to this process.

    dlrt and Slurm can renumber the visible cards from zero. In that case the
    ordered physical visibility list maps the local enumeration back to host
    indexes. DL-SMI outside those runtimes lists the host inventory, so the
    same list acts as a filter.

    Args:
        include_usage: Whether to include memory and utilization metrics.

    Returns:
        The detected devices, preserving physical host indexes.

    Raises:
        RuntimeError: If renumbered devices cannot be mapped to host indexes.

    """
    devices = _parse_dlsmi(_query_dlsmi(), include_usage=include_usage)
    if envs.GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS:
        optional = _query_dlsmi_optional()
        for dev in devices:
            metrics = optional.get(dev.index)
            if metrics:
                dev.power = metrics["power"]
                if include_usage:
                    dev.temperature = metrics["temperature"]
                    dev.power_used = metrics["power_used"]

    visible = _visible_device_indexes()
    if visible is None:
        return devices
    device_indexes = {dev.index for dev in devices}
    if all(index in device_indexes for index in visible):
        return [dev for dev in devices if dev.index in visible]
    if [dev.index for dev in devices] == list(range(len(devices))):
        if len(devices) != len(visible):
            msg = (
                "Cannot restore Denglin host device indexes: "
                f"expected {len(visible)} devices from the visibility environment, "
                f"but DL-SMI returned {len(devices)}"
            )
            raise RuntimeError(msg)
        for dev, physical_index in zip(devices, visible, strict=True):
            dev.index = physical_index
            dev.appendix["card_id"] = physical_index
        return devices
    return [dev for dev in devices if dev.index in visible]


def _parse_dlsmi(output: str, include_usage: bool) -> Devices:
    """
    Parse DL-SMI CSV output.

    Args:
        output: CSV rows matching _DLSMI_QUERY_FIELDS.
        include_usage: Whether to include memory and utilization metrics.

    Returns:
        Parsed devices ordered by physical index.

    Raises:
        RuntimeError: If required fields are missing or identities are duplicated.

    """
    devices: Devices = []
    seen_indexes: set[int] = set()
    seen_uuids: set[str] = set()
    for line_number, row in enumerate(
        csv.reader(output.splitlines(), skipinitialspace=True),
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
            msg = f"Invalid dlsmi device identity on row {line_number}"
            raise RuntimeError(msg)
        if index in seen_indexes or uuid in seen_uuids:
            msg = f"Duplicate dlsmi device identity on row {line_number}"
            raise RuntimeError(msg)
        seen_indexes.add(index)
        seen_uuids.add(uuid)

        bdf = values[4]
        appendix = {
            "card_id": index,
            "bdf": bdf,
        }
        numa = get_numa_node_by_bdf(_normalize_bdf_for_sysfs(bdf))
        if numa:
            appendix["numa"] = numa
        devices.append(
            Device(
                manufacturer=ManufacturerEnum.DENGLIN,
                index=index,
                name=name,
                uuid=uuid,
                driver_version=values[3] or None,
                memory=memory_total,
                memory_status=(
                    DeviceMemoryStatusEnum.HEALTHY
                    if envs.GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK
                    else DeviceMemoryStatusEnum.UNKNOWN
                ),
                memory_used=_as_int(values[6], 0) if include_usage else 0,
                cores_utilization=_as_number(values[7]) if include_usage else 0,
                memory_utilization=_as_number(values[8]) if include_usage else 0,
                appendix=appendix,
            ),
        )
    return sorted(devices, key=lambda dev: dev.index)


def _normalize_bdf_for_sysfs(bdf: str) -> str:
    """
    Convert a DL-SMI PCI address to the format used by Linux sysfs.
    """
    domain, separator, device = bdf.partition(":")
    if not separator:
        return bdf.lower()
    try:
        domain = f"{int(domain, 16):04x}"
    except ValueError:
        return bdf.lower()
    return f"{domain}:{device.lower()}"


def _as_int(value: str, default: int) -> int:
    """
    Convert a DL-SMI value to int without accepting fractional input.
    """
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_number(value: str) -> int | float:
    """
    Convert a numeric DL-SMI value, using zero for unavailable metrics.
    """
    number = _as_optional_number(value)
    return 0 if number is None else number


def _as_optional_number(value: str) -> int | float | None:
    """
    Convert a numeric DL-SMI value, preserving unavailable metrics as None.
    """
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return int(number) if number.is_integer() else number
