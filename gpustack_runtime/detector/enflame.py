from __future__ import annotations as __future_annotations__

import contextlib
import logging
import math
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from .. import envs
from ..logging import debug_log_exception, debug_log_warning
from . import pyefml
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

_PCI_VENDOR_ID = "0x1e36"
_DEFAULT_DRIVER_ACCESS_POINT = "/sys/bus/pci/devices"
_UUID_PREFIX = "GCU-"
_LEADING_VENDOR_PREFIX = re.compile(r"^enflame[\s_-]+", re.IGNORECASE)
_NON_NEGATIVE_INT_RE = re.compile(r"[0-9]+")


@dataclass
class _DetectedCard:
    bdf: str
    minor: int
    logic_id: int
    uuid: str
    name: str
    memory_total: int
    memory_used: int
    memory_utilization: float
    memory_status: DeviceMemoryStatusEnum
    cores_utilization: int
    temperature: float | None
    power: float | None
    power_used: float | None
    numa: str


class EnflameDetector(Detector):
    """
    Detect Enflame GCUs through EFML.
    """

    @staticmethod
    @lru_cache(maxsize=1)
    def is_supported() -> bool:
        """
        Check whether EFML is available and Enflame detection is enabled.

        Returns:
            True if Enflame detection can run, False otherwise.

        """
        if envs.GPUSTACK_RUNTIME_DETECT.lower() not in ("auto", "enflame"):
            logger.debug("Enflame detection is disabled by environment variable")
            return False
        if (
            not EnflameDetector.detect_pci_devices()
            and not envs.GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK
        ):
            logger.debug("No Enflame PCI devices found")
            return False
        try:
            pyefml.EfmlInit(False)
        except Exception:
            debug_log_exception(logger, "Failed to initialize EFML")
            return False
        return True

    @staticmethod
    @lru_cache(maxsize=1)
    def detect_pci_devices() -> dict[str, PCIDevice]:
        """
        List Enflame devices on the PCI bus, by address.

        Returns:
            The PCI devices, empty if there is none.

        """
        pci_devs = get_pci_devices(vendor=_PCI_VENDOR_ID)
        if not pci_devs:
            return {}
        return {dev.address: dev for dev in pci_devs}

    def __init__(self):
        super().__init__(ManufacturerEnum.ENFLAME)

    def detect_info(self) -> Devices | None:
        """
        Detect Enflame GCU inventory without usage metrics.

        Returns:
            A list of detected devices, or None if Enflame is not supported.

        """
        if not self.is_supported():
            return None
        try:
            return _detect_devices(include_usage=False)
        except pyefml.EFMLError:
            debug_log_exception(logger, "Failed to fetch Enflame devices")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process Enflame devices")
            raise

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        """
        Refresh Enflame GCU usage, merged into the given devices in place.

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
            try:
                return _detect_devices(include_usage=True)
            except pyefml.EFMLError:
                debug_log_exception(logger, "Failed to fetch Enflame device usage")
                raise
            except Exception:
                debug_log_exception(logger, "Failed to process Enflame device usage")
                raise
        if not devices:
            return devices
        try:
            pyefml.EfmlInit(False)
            return merge_devices_usage(devices, _query_usages(devices))
        except pyefml.EFMLError:
            debug_log_exception(logger, "Failed to fetch Enflame device usage")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process Enflame device usage")
            raise

    def _detect_combined(self) -> Devices | None:
        """
        Detect inventory and usage through one EFML device enumeration.

        Returns:
            A list of detected devices, or None if Enflame is not supported.

        """
        if not self.is_supported():
            return None
        try:
            return _detect_devices(include_usage=True)
        except pyefml.EFMLError:
            debug_log_exception(logger, "Failed to fetch Enflame devices")
            raise
        except Exception:
            debug_log_exception(logger, "Failed to process Enflame devices")
            raise

    def get_topology(self, devices: Devices | None = None) -> Topology | None:
        """
        Get PCIe, NUMA, and CPU topology for Enflame GCUs.

        Args:
            devices:
                The devices to describe, detected if None.

        Returns:
            The topology, or None if Enflame is not supported.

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

        bdfs: list[str | None] = []
        for i, dev in enumerate(devices):
            appendix = dev.appendix or {}
            bdf = normalize_pci_bdf(appendix.get("bdf"))
            bdfs.append(bdf)

            ret.devices_numa_affinities[i] = appendix.get("numa", "")
            ret.devices_cpu_affinities[i] = map_numa_node_to_cpu_affinity(
                ret.devices_numa_affinities[i],
            )
            ret.appendices[i]["index"] = dev.index
            if bdf:
                ret.appendices[i]["bdf"] = bdf
            if dev.uuid:
                ret.appendices[i]["uuid"] = dev.uuid
            if dev.name:
                ret.appendices[i]["name"] = dev.name

        pci_devices = _load_pci_devices_by_bdf([bdf for bdf in bdfs if bdf])
        for i in range(devices_count):
            for j in range(i + 1, devices_count):
                distance = get_pci_device_distance(
                    bdfs[i],
                    bdfs[j],
                    pci_devices=pci_devices,
                )
                ret.devices_distances[i][j] = distance
                ret.devices_distances[j][i] = distance

        return ret


def _detect_devices(include_usage: bool) -> Devices:
    """Query EFML devices and normalize inventory and optional usage metrics."""
    pyefml.EfmlInit(False)

    driver_version: str | None = None
    with contextlib.suppress(pyefml.EFMLError):
        raw_ver = pyefml.EfmlGetDriverVer().strip()
        if raw_ver:
            driver_version = raw_ver

    driver_access_point = _DEFAULT_DRIVER_ACCESS_POINT
    with contextlib.suppress(pyefml.EFMLError):
        raw_ap = pyefml.EfmlGetDriverAccessPoint().strip()
        if raw_ap:
            driver_access_point = raw_ap

    cards: list[_DetectedCard] = []
    seen_uuids: set[str] = set()
    seen_minors: set[int] = set()

    for dev_idx in range(pyefml.EfmlGetDevCount()):
        try:
            info = pyefml.EfmlGetDevInfo(dev_idx)
            raw_bdf = (
                f"{info.domain_id:04x}:{info.bus_id:02x}:"
                f"{info.dev_id:02x}.{info.func_id:x}"
            )
            bdf = normalize_pci_bdf(raw_bdf) or raw_bdf.lower()
            uuid = _normalize_uuid(pyefml.EfmlGetDevUuid(dev_idx))
            name = _query_device_name(dev_idx, info)
            mem = pyefml.EfmlGetDevMem(dev_idx)
            memory_total = byte_to_mebibyte(mem.mem_total_size)
            if not name or not uuid or memory_total <= 0:
                logger.debug(
                    "Skipping Enflame device %d: invalid name, UUID, or memory total",
                    dev_idx,
                )
                continue

            logic_id = int(info.logic_id)
            with contextlib.suppress(pyefml.EFMLError):
                logic_id = int(pyefml.EfmlGetDevLogicId(dev_idx))

            minor = _resolve_physical_minor(driver_access_point, bdf, logic_id)
            if minor is None:
                continue

            if uuid in seen_uuids:
                msg = f"Duplicate EFML device UUID {uuid!r} at enumeration index {dev_idx}"
                raise RuntimeError(msg)
            if minor in seen_minors:
                msg = (
                    f"Duplicate EFML physical minor {minor} "
                    f"at enumeration index {dev_idx}"
                )
                raise RuntimeError(msg)
            seen_uuids.add(uuid)
            seen_minors.add(minor)

            memory_status = _get_memory_status(dev_idx)
            power, power_used = _query_power(dev_idx)
            if include_usage:
                dtu_usage = pyefml.EfmlGetDevDtuUsage(dev_idx)
                cores_utilization = _clamp_utilization_percent(dtu_usage)
                # efml.h reports mem_total_size in bytes and mem_used in MiB.
                memory_used = max(0, int(mem.mem_used))
                memory_utilization = get_utilization(memory_used, memory_total)
                temperature = _query_temperature(dev_idx)
            else:
                cores_utilization = 0
                memory_used = 0
                memory_utilization = 0
                temperature = None
                power_used = None
        except pyefml.EFMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Enflame device %d, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        cards.append(
            _DetectedCard(
                bdf=bdf,
                minor=minor,
                logic_id=logic_id,
                uuid=uuid,
                name=name,
                memory_total=memory_total,
                memory_used=memory_used,
                memory_utilization=memory_utilization,
                memory_status=memory_status,
                cores_utilization=cores_utilization,
                temperature=temperature,
                power=power,
                power_used=power_used,
                numa=get_numa_node_by_bdf(bdf),
            ),
        )

    cards.sort(key=lambda c: (c.bdf, c.minor, c.uuid))

    devices: Devices = []
    for pos, card in enumerate(cards):
        appendix: dict[str, object] = {
            "minor_number": card.minor,
            "logic_id": card.logic_id,
            "bdf": card.bdf,
        }
        if card.numa:
            appendix["numa"] = card.numa

        dev_index = (
            card.minor if envs.GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY else pos
        )
        devices.append(
            Device(
                manufacturer=ManufacturerEnum.ENFLAME,
                index=dev_index,
                name=card.name,
                uuid=card.uuid,
                driver_version=driver_version,
                memory=card.memory_total,
                memory_used=card.memory_used,
                memory_utilization=card.memory_utilization,
                memory_status=card.memory_status,
                cores_utilization=card.cores_utilization,
                temperature=card.temperature,
                power=card.power,
                power_used=card.power_used,
                appendix=appendix,
            ),
        )

    return devices


def _query_usages(devices: Devices | None = None) -> Devices:
    """
    Query current Enflame usage metrics keyed by normalized UUID.

    Any previously detected UUID missing from the current pass (due to an
    unqueryable card error or disappeared handle) is explicitly reported as
    UNHEALTHY so it never retains a stale cached HEALTHY status.
    """
    usages: Devices = []
    seen_uuids: set[str] = set()
    queried_uuids: set[str] = set()

    for dev_idx in range(pyefml.EfmlGetDevCount()):
        try:
            uuid = _normalize_uuid(pyefml.EfmlGetDevUuid(dev_idx))
            mem = pyefml.EfmlGetDevMem(dev_idx)
            dtu_usage = pyefml.EfmlGetDevDtuUsage(dev_idx)
        except pyefml.EFMLError as e:
            if not _is_unqueryable_device_error(e):
                raise
            logger.debug(
                "Failed to query Enflame device %d usage, skipping it: %s",
                dev_idx,
                e,
            )
            continue

        memory_total = byte_to_mebibyte(mem.mem_total_size)
        if not uuid or memory_total <= 0:
            logger.debug(
                "Skipping Enflame device %d usage: invalid UUID or memory total",
                dev_idx,
            )
            continue
        if uuid in seen_uuids:
            msg = f"Duplicate EFML device UUID {uuid!r} at enumeration index {dev_idx}"
            raise RuntimeError(msg)
        seen_uuids.add(uuid)

        memory_used = max(0, int(mem.mem_used))
        _, power_used = _query_power(dev_idx)
        queried_uuids.add(uuid)
        usages.append(
            Device(
                uuid=uuid,
                cores_utilization=_clamp_utilization_percent(dtu_usage),
                memory_used=memory_used,
                memory_utilization=get_utilization(memory_used, memory_total),
                memory_status=_get_memory_status(dev_idx),
                temperature=_query_temperature(dev_idx),
                power_used=power_used,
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


def _is_unqueryable_device_error(error: pyefml.EFMLError) -> bool:
    """Return whether an EFML error indicates a single unqueryable card."""
    return error.value in (
        pyefml.EFML_ERROR_TIMEOUT,
        pyefml.EFML_ERROR_FAIL,
    )


def _decode(value: str | bytes | None) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.split(b"\0", 1)[0].decode("utf-8", errors="replace")
    return value


def _normalize_device_name(raw_name: str) -> str:
    """Strip leading Enflame brand prefixes while a non-empty name remains."""
    name = raw_name.strip()
    if not name:
        return ""
    while True:
        trimmed = _LEADING_VENDOR_PREFIX.sub("", name).strip()
        if not trimmed or trimmed == name:
            break
        name = trimmed
    return name


def _normalize_uuid(raw_uuid: str | None) -> str:
    """Normalize an EFML UUID, prefixing with GCU- idempotently."""
    uuid = (raw_uuid or "").strip()
    if not uuid:
        return ""
    if uuid.startswith(_UUID_PREFIX):
        return uuid
    return f"{_UUID_PREFIX}{uuid}"


def _query_device_name(dev_idx: int, info: pyefml.c_efmlDeviceInfo_t) -> str:
    """Prefer EfmlGetDevSKU over info.name when supported and non-empty."""
    try:
        sku = pyefml.EfmlGetDevSKU(dev_idx)
    except pyefml.EFMLError as e:
        if e.value not in (
            pyefml.EFML_ERROR_NOT_SUPPORTED,
            pyefml.EFML_ERROR_FUNCTION_NOT_FOUND,
        ):
            raise
        sku = ""
    name = _normalize_device_name(sku)
    if name:
        return name
    return _normalize_device_name(_decode(info.name))


def _read_sysfs_dev_entry(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _parse_major_minor(raw: str) -> int | None:
    parts = raw.strip().split(":")
    if len(parts) != 2:
        return None
    major_str, minor_str = parts[0].strip(), parts[1].strip()
    if not _NON_NEGATIVE_INT_RE.fullmatch(
        major_str,
    ) or not _NON_NEGATIVE_INT_RE.fullmatch(minor_str):
        return None
    return int(minor_str)


def _resolve_physical_minor(
    driver_access_point: str,
    bdf: str,
    logic_id: int,
) -> int | None:
    """Resolve kernel minor number from sysfs dev entry, falling back on ENOENT."""
    path = Path(driver_access_point) / bdf / "enflame" / f"gcu{logic_id}" / "dev"
    try:
        raw = _read_sysfs_dev_entry(path)
    except FileNotFoundError:
        logger.debug(
            "Enflame sysfs dev entry absent at %s; falling back to logic_id %d",
            path,
            logic_id,
        )
        return logic_id
    except (OSError, ValueError) as e:
        logger.debug("Failed to read Enflame sysfs dev entry %s: %s", path, e)
        return None

    minor = _parse_major_minor(raw)
    if minor is None:
        logger.debug(
            "Malformed Enflame sysfs dev entry %s (%r), skipping device",
            path,
            raw.strip(),
        )
        return None
    return minor


def _get_memory_status(dev_idx: int) -> DeviceMemoryStatusEnum:
    """Evaluate device health via Health -> IsHealth -> EccStatus, failing open."""
    if envs.GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK:
        return DeviceMemoryStatusEnum.HEALTHY

    try:
        healthy = pyefml.EfmlGetDevHealth(dev_idx)
    except pyefml.EFMLError as e:
        if e.value not in (
            pyefml.EFML_ERROR_NOT_SUPPORTED,
            pyefml.EFML_ERROR_FUNCTION_NOT_FOUND,
        ):
            debug_log_warning(logger, "Failed to read Enflame device health: %s", e)
            return DeviceMemoryStatusEnum.HEALTHY
    else:
        return (
            DeviceMemoryStatusEnum.HEALTHY
            if healthy
            else DeviceMemoryStatusEnum.UNHEALTHY
        )

    try:
        healthy = pyefml.EfmlGetDevIsHealth(dev_idx)
    except pyefml.EFMLError as e:
        if e.value not in (
            pyefml.EFML_ERROR_NOT_SUPPORTED,
            pyefml.EFML_ERROR_FUNCTION_NOT_FOUND,
        ):
            debug_log_warning(
                logger,
                "Failed to read Enflame device health status: %s",
                e,
            )
            return DeviceMemoryStatusEnum.HEALTHY
    else:
        return (
            DeviceMemoryStatusEnum.HEALTHY
            if healthy
            else DeviceMemoryStatusEnum.UNHEALTHY
        )

    try:
        ecc = pyefml.EfmlGetDevEccStatus(dev_idx)
        if ecc.ecnt_db > 0:
            return DeviceMemoryStatusEnum.UNHEALTHY
    except pyefml.EFMLError as e:
        debug_log_warning(logger, "Failed to read Enflame device ECC status: %s", e)

    return DeviceMemoryStatusEnum.HEALTHY


def _clamp_utilization_percent(value: float) -> int:
    if not math.isfinite(value) or value <= 0:
        return 0
    if value >= 100:
        return 100
    return round(value)


def _query_temperature(dev_idx: int) -> float | None:
    with contextlib.suppress(pyefml.EFMLError):
        temp = pyefml.EfmlGetDevTempV2(dev_idx)
        val = float(temp.cur_asic_temp)
        if math.isfinite(val):
            return val
    return None


def _query_power(dev_idx: int) -> tuple[float | None, float | None]:
    with contextlib.suppress(pyefml.EFMLError):
        pwr = pyefml.EfmlGetDevPwr(dev_idx)
        cap = float(pwr.pwr_capability)
        used = float(pwr.cur_pwr_consumption)
        return (
            cap if math.isfinite(cap) and cap >= 0 else None,
            used if math.isfinite(used) and used >= 0 else None,
        )
    return None, None
