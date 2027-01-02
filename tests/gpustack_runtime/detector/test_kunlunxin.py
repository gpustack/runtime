from __future__ import annotations as __future_annotations__

import functools
import logging
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest

from gpustack_runtime import envs
from gpustack_runtime.detector import (
    Device,
    DeviceMemoryStatusEnum,
    ManufacturerEnum,
    kunlunxin,
    pyxpuml,
)
from gpustack_runtime.detector.__types__ import (
    _IDENTITY_CACHE,
    Detector,
    TopologyDistanceEnum,
)
from gpustack_runtime.detector.__utils__ import (
    _load_pci_devices_by_bdf as real_load_pci_devices_by_bdf,
)
from gpustack_runtime.detector.__utils__ import (
    get_pci_device_distance as real_get_pci_device_distance,
)
from gpustack_runtime.detector.__utils__ import (
    get_pci_devices as real_get_pci_devices,
)
from gpustack_runtime.detector.kunlunxin import KunlunxinDetector

if TYPE_CHECKING:
    from pathlib import Path

_MIB = 1024 * 1024
_EXPECTED_MEMORY_UTILIZATION = 3.12
_EXPECTED_POWER_USED = 125.5
_FIRST_UUID = "XPU-00000000-0000-0000-0000-000000000001"
_SECOND_UUID = "XPU-00000000-0000-0000-0000-000000000002"
_THIRD_UUID = "XPU-00000000-0000-0000-0000-000000000003"
_IS_SUPPORTED = KunlunxinDetector.is_supported
_DETECT_PCI_DEVICES = KunlunxinDetector.detect_pci_devices


@dataclass
class _FakeCard:
    uuid: str
    name: str = "Kunlunxin P800 PCIe"
    bdf: str = "0000:07:00.0"
    minor: int = 0
    total_mib: int = 65536
    used_mib: int = 1024
    xpu_util: int = 35
    temperature: int = 48
    power_mw: int = 125500
    state: int = pyxpuml.XPUML_DEVICE_STATE_RUNNING
    ecc_uncorrected_volatile: int = 0
    processes: list[object] = field(default_factory=list)


class _FakeXPUML:
    def __init__(self, cards: list[_FakeCard] | None = None):
        self.cards: list[_FakeCard] = (
            list(cards)
            if cards is not None
            else [
                _FakeCard(
                    uuid=_SECOND_UUID,
                    name="XPU-R200",
                    bdf="0000:3b:00.0",
                    minor=3,
                    total_mib=32768,
                    used_mib=4096,
                    xpu_util=60,
                    temperature=55,
                    power_mw=180000,
                ),
                _FakeCard(
                    uuid=_FIRST_UUID,
                    name="Kunlunxin P800 PCIe",
                    bdf="0000:07:00.0",
                    minor=1,
                    total_mib=65536,
                    used_mib=2048,
                    xpu_util=25,
                    temperature=42,
                    power_mw=125500,
                ),
            ]
        )
        self.driver_version = "5.0.21.47"
        self.calls: list[tuple[str, object]] = []
        self.errors: dict[object, BaseException] = {}

    def _call(self, name: str, handle: object = None) -> None:
        self.calls.append((name, handle))
        err = self.errors.get((name, handle), self.errors.get(name))
        if err is not None:
            raise err

    def xpumlInit(self) -> None:
        self._call("xpumlInit")

    def xpumlSystemGetDriverVersion(self) -> str:
        self._call("xpumlSystemGetDriverVersion")
        return self.driver_version

    def xpumlDeviceGetCount(self) -> int:
        self._call("xpumlDeviceGetCount")
        return len(self.cards)

    def xpumlDeviceGetHandleByIndex(self, index: int) -> int:
        self._call("xpumlDeviceGetHandleByIndex", index)
        return index

    def xpumlDeviceGetName(self, handle: int) -> str:
        self._call("xpumlDeviceGetName", handle)
        return self.cards[handle].name

    def xpumlDeviceGetUUID(self, handle: int) -> str:
        self._call("xpumlDeviceGetUUID", handle)
        return self.cards[handle].uuid

    def xpumlDeviceGetMinorNumber(self, handle: int) -> int:
        self._call("xpumlDeviceGetMinorNumber", handle)
        return self.cards[handle].minor

    def xpumlDeviceGetPciInfo(self, handle: int) -> SimpleNamespace:
        self._call("xpumlDeviceGetPciInfo", handle)
        return SimpleNamespace(busId=self.cards[handle].bdf.encode())

    def xpumlDeviceGetMemoryInfo(self, handle: int) -> SimpleNamespace:
        self._call("xpumlDeviceGetMemoryInfo", handle)
        card = self.cards[handle]
        return SimpleNamespace(
            totalGlobalMemory=card.total_mib * _MIB,
            usedGlobalMemory=card.used_mib * _MIB,
            freeGlobalMemory=max(0, card.total_mib - card.used_mib) * _MIB,
        )

    def xpumlDeviceGetUtilizationRates(self, handle: int) -> SimpleNamespace:
        self._call("xpumlDeviceGetUtilizationRates", handle)
        return SimpleNamespace(xpu=self.cards[handle].xpu_util, memory=0)

    def xpumlDeviceGetTemperature(
        self,
        handle: int,
        sensor: int = pyxpuml.XPUML_TEMPERATURE_XPU,
    ) -> int:
        self._call("xpumlDeviceGetTemperature", handle)
        assert sensor == pyxpuml.XPUML_TEMPERATURE_XPU
        return self.cards[handle].temperature

    def xpumlDeviceGetPowerUsage(self, handle: int) -> int:
        self._call("xpumlDeviceGetPowerUsage", handle)
        return self.cards[handle].power_mw

    def xpumlDeviceGetState(self, handle: int) -> int:
        self._call("xpumlDeviceGetState", handle)
        return self.cards[handle].state

    def xpumlDeviceGetTotalEccErrors(
        self,
        handle: int,
        error_type: int,
        counter_type: int,
    ) -> int:
        self._call("xpumlDeviceGetTotalEccErrors", handle)
        assert error_type == pyxpuml.XPUML_MEMORY_ERROR_TYPE_UNCORRECTED
        assert counter_type == pyxpuml.XPUML_VOLATILE_ECC
        return self.cards[handle].ecc_uncorrected_volatile

    def xpumlDeviceGetComputeRunningProcesses(self, handle: int) -> list[object]:
        self._call("xpumlDeviceGetComputeRunningProcesses", handle)
        return list(self.cards[handle].processes)


def _create_sysfs_pci_device(
    sysfs_root: Path,
    topo_rel_path: str,
    bdf: str,
    *,
    pci_class: str = "0x078000",
    vendor: str = "0x1d22",
    numa_node: int | None = 0,
    include_config: bool = True,
) -> Path:
    real_dev = sysfs_root / "devices" / topo_rel_path / bdf
    real_dev.mkdir(parents=True, exist_ok=True)
    (real_dev / "class").write_text(f"{pci_class}\n", encoding="utf-8")
    (real_dev / "vendor").write_text(f"{vendor}\n", encoding="utf-8")
    if include_config:
        (real_dev / "config").write_bytes(b"\x22\x1d\x00\x80" + b"\x00" * 60)
    if numa_node is not None:
        (real_dev / "numa_node").write_text(f"{numa_node}\n", encoding="utf-8")

    bus_devices = sysfs_root / "bus" / "pci" / "devices"
    bus_devices.mkdir(parents=True, exist_ok=True)
    link = bus_devices / bdf
    if link.exists() or link.is_symlink():
        link.unlink()
    link.symlink_to(real_dev)
    return real_dev


@pytest.fixture
def fake_xpuml(monkeypatch) -> _FakeXPUML:
    fake = _FakeXPUML()
    for name in (
        "xpumlInit",
        "xpumlSystemGetDriverVersion",
        "xpumlDeviceGetCount",
        "xpumlDeviceGetHandleByIndex",
        "xpumlDeviceGetName",
        "xpumlDeviceGetUUID",
        "xpumlDeviceGetMinorNumber",
        "xpumlDeviceGetPciInfo",
        "xpumlDeviceGetMemoryInfo",
        "xpumlDeviceGetUtilizationRates",
        "xpumlDeviceGetTemperature",
        "xpumlDeviceGetPowerUsage",
        "xpumlDeviceGetState",
        "xpumlDeviceGetTotalEccErrors",
        "xpumlDeviceGetComputeRunningProcesses",
    ):
        monkeypatch.setattr(kunlunxin.pyxpuml, name, getattr(fake, name))
    return fake


@pytest.fixture(autouse=True)
def _isolated_kunlunxin(monkeypatch, tmp_path, fake_xpuml):
    state = _IDENTITY_CACHE.state(ManufacturerEnum.KUNLUNXIN)
    with state.condition:
        state.entry = None
        state.flight = None

    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "Auto", raising=False)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK",
        False,
        raising=False,
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        True,
        raising=False,
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY",
        False,
        raising=False,
    )
    monkeypatch.setattr(
        kunlunxin,
        "_SYSFS_PCI_DEVICES_PATH",
        str(tmp_path / "sys" / "bus" / "pci" / "devices"),
    )
    monkeypatch.setattr(kunlunxin, "get_numa_node_by_bdf", lambda _bdf: "0")
    monkeypatch.setattr(
        KunlunxinDetector,
        "is_supported",
        staticmethod(lambda: True),
    )
    fake_xpuml.calls.clear()
    yield
    with state.condition:
        state.entry = None
        state.flight = None


def test_detector_does_not_override_detect():
    assert type(KunlunxinDetector()).detect is Detector.detect


def test_detect_pci_devices_dual_vendor_and_scoped_classes(monkeypatch, tmp_path):
    sysfs = tmp_path / "sys"
    # Positive: 0780 with both Kunlunxin vendor IDs (0x1d22 and 0x2057), plus 0x12.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:07:00.0",
        pci_class="0x078000",
        vendor="0x1d22",
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:08:00.0",
        pci_class="0x078000",
        vendor="0x2057",
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:03.0",
        "0000:09:00.0",
        pci_class="0x120000",
        vendor="0x1d22",
    )
    # Negative: non-Kunlunxin 0780 (Intel ME) and Baidu 0200 NIC, plus empty config.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:16.0",
        "0000:00:16.0",
        pci_class="0x078000",
        vendor="0x8086",
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:17.0",
        "0000:0a:00.0",
        pci_class="0x020000",
        vendor="0x1d22",
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:18.0",
        "0000:0b:00.0",
        pci_class="0x078000",
        vendor="0x1d22",
        include_config=False,
    )

    monkeypatch.setattr(
        kunlunxin,
        "get_pci_devices",
        functools.partial(real_get_pci_devices, sysfs_root=str(sysfs)),
    )
    _DETECT_PCI_DEVICES.cache_clear()
    try:
        found = _DETECT_PCI_DEVICES()
    finally:
        _DETECT_PCI_DEVICES.cache_clear()

    assert set(found) == {"0000:07:00.0", "0000:08:00.0", "0000:09:00.0"}
    assert "0780" not in envs.GPUSTACK_RUNTIME_DETECT_PCI_CLASS_PREFIXES


def test_is_supported_respects_env_pci_check_and_init_errors(monkeypatch, fake_xpuml):
    monkeypatch.setattr(KunlunxinDetector, "is_supported", _IS_SUPPORTED)

    # Disabled by GPUSTACK_RUNTIME_DETECT.
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "NVIDIA", raising=False)
    _IS_SUPPORTED.cache_clear()
    assert KunlunxinDetector.is_supported() is False

    # Enabled, no PCI devices, PCI check active -> False.
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "Kunlunxin", raising=False)
    monkeypatch.setattr(
        KunlunxinDetector,
        "detect_pci_devices",
        staticmethod(dict),
    )
    _IS_SUPPORTED.cache_clear()
    assert KunlunxinDetector.is_supported() is False

    # Enabled, no PCI devices, NO_PCI_CHECK=True -> True when xpumlInit succeeds.
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK",
        True,
        raising=False,
    )
    _IS_SUPPORTED.cache_clear()
    assert KunlunxinDetector.is_supported() is True

    # xpumlInit raises -> False.
    fake_xpuml.errors["xpumlInit"] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_LIBRARY_NOT_FOUND,
    )
    _IS_SUPPORTED.cache_clear()
    assert KunlunxinDetector.is_supported() is False
    _IS_SUPPORTED.cache_clear()


def test_unsupported_returns_none(monkeypatch):
    monkeypatch.setattr(
        KunlunxinDetector,
        "is_supported",
        staticmethod(lambda: False),
    )
    det = KunlunxinDetector()
    assert det.detect_info() is None
    assert det.detect_usage() is None
    assert det._detect_combined() is None
    assert det.get_topology() is None


@pytest.mark.parametrize(
    "raw_name, expected",
    [
        ("Kunlunxin P800 PCIe", "P800 PCIe"),
        ("XPU-R200", "R200"),
        ("XPU P800", "P800"),
        ("Kunlunxin XPU-P900 OAM", "P900 OAM"),
        ("XPU", "XPU"),
        ("XPU-", "XPU-"),
        ("   ", ""),
    ],
)
def test_normalize_device_name_strips_prefixes(raw_name, expected):
    assert kunlunxin._normalize_device_name(raw_name) == expected


def test_detect_info_sorts_normalizes_and_omits_usage():
    devices = KunlunxinDetector().detect_info()

    assert [dev.uuid for dev in devices] == [_FIRST_UUID, _SECOND_UUID]
    assert [dev.index for dev in devices] == [0, 1]

    first, second = devices
    assert first.manufacturer is ManufacturerEnum.KUNLUNXIN
    assert first.name == "P800 PCIe"
    assert first.driver_version == "5.0.21.47"
    assert first.memory == 65536
    assert first.memory_used == 0
    assert first.cores_utilization == 0
    assert first.memory_utilization == 0
    assert first.temperature is None
    assert first.power_used is None
    assert first.memory_status is DeviceMemoryStatusEnum.HEALTHY
    assert first.appendix == {
        "minor_number": 1,
        "bdf": "0000:07:00.0",
        "numa": "0",
    }

    assert second.name == "R200"
    assert second.appendix == {
        "minor_number": 3,
        "bdf": "0000:3b:00.0",
        "numa": "0",
    }


def test_detect_info_physical_index_priority(monkeypatch):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY",
        True,
        raising=False,
    )
    devices = KunlunxinDetector().detect_info()
    assert [dev.index for dev in devices] == [1, 3]


def test_detect_info_suppresses_driver_version_error(fake_xpuml):
    fake_xpuml.errors["xpumlSystemGetDriverVersion"] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_NOT_SUPPORTED,
    )
    devices = KunlunxinDetector().detect_info()
    assert len(devices) == 2
    assert all(dev.driver_version is None for dev in devices)


def test_detect_info_omits_empty_numa(monkeypatch):
    monkeypatch.setattr(kunlunxin, "get_numa_node_by_bdf", lambda _bdf: "")
    devices = KunlunxinDetector().detect_info()
    assert all("numa" not in dev.appendix for dev in devices)


def test_sriov_pf_skip_and_errors(tmp_path, caplog):
    sysfs_pci = tmp_path / "sys" / "bus" / "pci" / "devices"
    pf_dir = sysfs_pci / "0000:07:00.0"
    pf_dir.mkdir(parents=True)
    (pf_dir / "sriov_numvfs").write_text("4\n", encoding="utf-8")

    zero_dir = sysfs_pci / "0000:3b:00.0"
    zero_dir.mkdir(parents=True)
    (zero_dir / "sriov_numvfs").write_text("0\n", encoding="utf-8")

    devices = KunlunxinDetector().detect_info()
    assert [dev.uuid for dev in devices] == [_SECOND_UUID]

    # Malformed sriov_numvfs is treated as unqueryable card error (skip with debug log).
    (pf_dir / "sriov_numvfs").write_text("not-an-int\n", encoding="utf-8")
    caplog.set_level(logging.DEBUG, logger=kunlunxin.__name__)
    devices = KunlunxinDetector().detect_info()
    assert [dev.uuid for dev in devices] == [_SECOND_UUID]
    assert "sriov_numvfs" in caplog.text

    # Negative sriov_numvfs is also skipped.
    (pf_dir / "sriov_numvfs").write_text("-1\n", encoding="utf-8")
    devices = KunlunxinDetector().detect_info()
    assert [dev.uuid for dev in devices] == [_SECOND_UUID]


def test_sriov_non_enoent_oserror_is_skipped(monkeypatch, caplog):
    def fake_read_sriov_numvfs(bdf: str) -> int:
        if bdf == "0000:07:00.0":
            msg = "permission denied"
            raise PermissionError(msg)
        return 0

    monkeypatch.setattr(kunlunxin, "_read_sriov_numvfs", fake_read_sriov_numvfs)
    caplog.set_level(logging.DEBUG, logger=kunlunxin.__name__)
    devices = KunlunxinDetector().detect_info()
    assert [dev.uuid for dev in devices] == [_SECOND_UUID]
    assert "sriov_numvfs" in caplog.text


def test_minor_255_rejected(fake_xpuml):
    fake_xpuml.cards[0].minor = 255
    with pytest.raises(RuntimeError, match="255"):
        KunlunxinDetector().detect_info()


def test_duplicate_uuid_and_duplicate_minor_rejected(fake_xpuml):
    fake_xpuml.cards[1].uuid = fake_xpuml.cards[0].uuid
    with pytest.raises(RuntimeError, match="Duplicate"):
        KunlunxinDetector().detect_info()

    fake_xpuml.cards[1].uuid = _FIRST_UUID
    fake_xpuml.cards[1].minor = fake_xpuml.cards[0].minor
    with pytest.raises(RuntimeError, match="Duplicate"):
        KunlunxinDetector().detect_info()


def test_sysfs_minor_crosscheck_match_and_mismatch(tmp_path):
    sysfs_pci = tmp_path / "sys" / "bus" / "pci" / "devices"
    dev_file = sysfs_pci / "0000:07:00.0" / "kunlun" / "xpu1" / "dev"
    dev_file.parent.mkdir(parents=True)
    dev_file.write_text("240:1\n", encoding="utf-8")

    devices = KunlunxinDetector().detect_info()
    assert [dev.uuid for dev in devices] == [_FIRST_UUID, _SECOND_UUID]

    dev_file.write_text("240:9\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="minor"):
        KunlunxinDetector().detect_info()

    dev_file.write_text("bad-format\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="major:minor"):
        KunlunxinDetector().detect_info()


@pytest.mark.parametrize("field", ["name", "uuid", "total_mib"])
def test_invalid_identity_card_is_skipped(fake_xpuml, field):
    setattr(fake_xpuml.cards[0], field, 0 if field == "total_mib" else "")
    devices = KunlunxinDetector().detect_info()
    assert [dev.uuid for dev in devices] == [_FIRST_UUID]


def test_detect_combined_and_usage_metrics(fake_xpuml):
    det = KunlunxinDetector()
    devices = det._detect_combined()
    assert [dev.uuid for dev in devices] == [_FIRST_UUID, _SECOND_UUID]
    first = devices[0]
    assert first.memory_used == 2048
    assert first.memory_utilization == _EXPECTED_MEMORY_UTILIZATION
    assert first.cores_utilization == 25
    assert first.temperature == 42
    assert first.power_used == _EXPECTED_POWER_USED

    # Sentinel clamping and error suppression.
    fake_xpuml.cards[1].xpu_util = pyxpuml.XPUML_VALUE_NOT_AVAILABLE
    fake_xpuml.cards[1].temperature = 0xFFFFFFFF
    fake_xpuml.errors[("xpumlDeviceGetPowerUsage", 1)] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_NOT_SUPPORTED,
    )
    fake_xpuml.cards[0].xpu_util = 150
    refreshed = det.detect_usage(devices)
    assert refreshed is devices
    assert devices[0].cores_utilization == 0
    assert devices[0].temperature is None
    assert devices[0].power_used is None
    assert devices[1].cores_utilization == 100


def test_detect_usage_without_devices_enumerates_once(fake_xpuml):
    devices = KunlunxinDetector().detect_usage()
    assert [dev.uuid for dev in devices] == [_FIRST_UUID, _SECOND_UUID]
    assert [name for name, _ in fake_xpuml.calls].count("xpumlDeviceGetCount") == 1


def test_detect_caches_identity_without_leaking_usage(fake_xpuml):
    det = KunlunxinDetector()
    with_usage = det.detect(usage=True)
    fake_xpuml.calls.clear()

    without_usage = det.detect(usage=False)
    assert with_usage[0].memory_used == 2048
    assert without_usage[0].memory_used == 0
    assert without_usage[0].cores_utilization == 0
    assert without_usage[0].memory_utilization == 0
    assert without_usage[0].temperature is None
    assert without_usage[0].power_used is None
    assert fake_xpuml.calls == []


def test_health_check_disabled_reports_healthy_without_calling_health_apis(
    fake_xpuml,
):
    fake_xpuml.cards[0].state = pyxpuml.XPUML_DEVICE_STATE_ERROR
    fake_xpuml.cards[1].ecc_uncorrected_volatile = 5

    devices = KunlunxinDetector().detect_info()
    assert all(dev.memory_status is DeviceMemoryStatusEnum.HEALTHY for dev in devices)
    called_names = {name for name, _ in fake_xpuml.calls}
    assert "xpumlDeviceGetState" not in called_names
    assert "xpumlDeviceGetTotalEccErrors" not in called_names


@pytest.mark.parametrize(
    "state, expected",
    [
        (pyxpuml.XPUML_DEVICE_STATE_RUNNING, DeviceMemoryStatusEnum.HEALTHY),
        (pyxpuml.XPUML_DEVICE_STATE_ERROR, DeviceMemoryStatusEnum.UNHEALTHY),
        (pyxpuml.XPUML_DEVICE_STATE_IN_EXCEPTION, DeviceMemoryStatusEnum.UNHEALTHY),
    ],
)
def test_health_check_device_state(monkeypatch, fake_xpuml, state, expected):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    fake_xpuml.cards = [_FakeCard(uuid=_FIRST_UUID, state=state)]
    (dev,) = KunlunxinDetector().detect_info()
    assert dev.memory_status is expected


def test_health_check_volatile_uncorrectable_ecc(monkeypatch, fake_xpuml):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    fake_xpuml.cards = [_FakeCard(uuid=_FIRST_UUID, ecc_uncorrected_volatile=1)]
    (dev,) = KunlunxinDetector().detect_info()
    assert dev.memory_status is DeviceMemoryStatusEnum.UNHEALTHY


@pytest.mark.parametrize(
    "procs_error",
    [
        None,
        pyxpuml.XPUMLError(pyxpuml.XPUML_ERROR_NOT_FOUND),
        pyxpuml.XPUMLError(pyxpuml.XPUML_ERROR_NO_DATA),
    ],
)
def test_health_check_p800_idle_sensor_fault_positive(
    monkeypatch,
    fake_xpuml,
    procs_error,
):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    fake_xpuml.cards = [
        _FakeCard(
            uuid=_FIRST_UUID,
            used_mib=0,
            xpu_util=100,
            temperature=0xFFFFFFFF,
            processes=[],
        ),
    ]
    if procs_error is not None:
        fake_xpuml.errors["xpumlDeviceGetComputeRunningProcesses"] = procs_error

    (dev,) = KunlunxinDetector().detect_info()
    assert dev.memory_status is DeviceMemoryStatusEnum.UNHEALTHY


@pytest.mark.parametrize(
    "overrides, procs_error",
    [
        ({"used_mib": 16}, None),
        ({"xpu_util": 99}, None),
        ({"temperature": 45}, None),
        ({"processes": [SimpleNamespace(pid=1234)]}, None),
        ({}, pyxpuml.XPUMLError(pyxpuml.XPUML_ERROR_NOT_SUPPORTED)),
    ],
)
def test_health_check_p800_idle_sensor_fault_negative(
    monkeypatch,
    fake_xpuml,
    overrides,
    procs_error,
):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    card_kwargs = {
        "uuid": _FIRST_UUID,
        "used_mib": 0,
        "xpu_util": 100,
        "temperature": 0xFFFFFFFF,
        "processes": [],
    }
    card_kwargs.update(overrides)
    fake_xpuml.cards = [_FakeCard(**card_kwargs)]
    if procs_error is not None:
        fake_xpuml.errors["xpumlDeviceGetComputeRunningProcesses"] = procs_error

    (dev,) = KunlunxinDetector().detect_info()
    assert dev.memory_status is DeviceMemoryStatusEnum.HEALTHY


def test_health_check_fails_open_on_driver_errors(monkeypatch, fake_xpuml):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    fake_xpuml.errors["xpumlDeviceGetState"] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_NOT_SUPPORTED,
    )
    fake_xpuml.errors["xpumlDeviceGetTotalEccErrors"] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_VXPU_ECC_NOT_SUPPORTED,
    )
    devices = KunlunxinDetector().detect_info()
    assert all(dev.memory_status is DeviceMemoryStatusEnum.HEALTHY for dev in devices)


@pytest.mark.parametrize(
    "error_code",
    [
        pyxpuml.XPUML_ERROR_XPU_IS_LOST,
        pyxpuml.XPUML_ERROR_RESET_REQUIRED,
        pyxpuml.XPUML_ERROR_TIMEOUT,
        pyxpuml.XPUML_ERROR_IRQ_ISSUE,
        pyxpuml.XPUML_ERROR_CORRUPTED_INFOROM,
        pyxpuml.XPUML_ERROR_IN_USE,
        pyxpuml.XPUML_ERROR_OPERATING_SYSTEM,
        pyxpuml.XPUML_ERROR_UNKNOWN,
    ],
)
def test_unqueryable_card_error_is_skipped(fake_xpuml, error_code):
    fake_xpuml.errors[("xpumlDeviceGetMemoryInfo", 0)] = pyxpuml.XPUMLError(error_code)
    devices = KunlunxinDetector().detect_info()
    assert [dev.uuid for dev in devices] == [_FIRST_UUID]


def test_structural_card_error_is_reraised(fake_xpuml):
    fake_xpuml.errors[("xpumlDeviceGetMemoryInfo", 0)] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_NO_PERMISSION,
    )
    with pytest.raises(pyxpuml.XPUMLError) as exc_info:
        KunlunxinDetector().detect_info()
    assert exc_info.value.value == pyxpuml.XPUML_ERROR_NO_PERMISSION


def test_detect_usage_marks_lost_or_disappeared_card_unhealthy(fake_xpuml):
    det = KunlunxinDetector()
    devices = det.detect_info()
    assert all(dev.memory_status is DeviceMemoryStatusEnum.HEALTHY for dev in devices)

    # Card at handle 1 (_FIRST_UUID) becomes lost during usage refresh.
    fake_xpuml.errors[("xpumlDeviceGetMemoryInfo", 1)] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_XPU_IS_LOST,
    )
    det.detect_usage(devices)

    by_uuid = {dev.uuid: dev for dev in devices}
    assert by_uuid[_FIRST_UUID].memory_status is DeviceMemoryStatusEnum.UNHEALTHY
    assert by_uuid[_SECOND_UUID].memory_status is DeviceMemoryStatusEnum.HEALTHY
    assert by_uuid[_SECOND_UUID].memory_used == 4096

    # Card completely disappears from enumeration count.
    fake_xpuml.errors.clear()
    fake_xpuml.cards = [fake_xpuml.cards[0]]  # only _SECOND_UUID remains
    by_uuid[_FIRST_UUID].memory_status = DeviceMemoryStatusEnum.HEALTHY
    det.detect_usage(devices)
    assert by_uuid[_FIRST_UUID].memory_status is DeviceMemoryStatusEnum.UNHEALTHY
    assert by_uuid[_SECOND_UUID].memory_status is DeviceMemoryStatusEnum.HEALTHY


def test_detect_usage_reraises_structural_and_duplicate_uuid_errors(fake_xpuml):
    det = KunlunxinDetector()
    devices = det.detect_info()

    fake_xpuml.errors[("xpumlDeviceGetMemoryInfo", 0)] = pyxpuml.XPUMLError(
        pyxpuml.XPUML_ERROR_NO_PERMISSION,
    )
    with pytest.raises(pyxpuml.XPUMLError) as exc_info:
        det.detect_usage(devices)
    assert exc_info.value.value == pyxpuml.XPUML_ERROR_NO_PERMISSION

    fake_xpuml.errors.clear()
    fake_xpuml.cards[1].uuid = fake_xpuml.cards[0].uuid
    with pytest.raises(RuntimeError, match="Duplicate"):
        det.detect_usage(devices)


def test_get_topology_sysfs_distances_and_structured_dict(monkeypatch, tmp_path):
    sysfs = tmp_path / "sys"
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:00.0",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:01.0",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:05:00.0",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:17/0000:17:01.0",
        "0000:18:00.0",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:80/0000:80:01.0",
        "0000:81:00.0",
        numa_node=1,
    )

    monkeypatch.setattr(
        kunlunxin,
        "_load_pci_devices_by_bdf",
        functools.partial(real_load_pci_devices_by_bdf, sysfs_root=str(sysfs)),
    )
    monkeypatch.setattr(
        kunlunxin,
        "get_pci_device_distance",
        functools.partial(real_get_pci_device_distance, sysfs_root=str(sysfs)),
    )
    monkeypatch.setattr(
        kunlunxin,
        "map_numa_node_to_cpu_affinity",
        lambda numa: {"0": "0-15", "1": "16-31"}.get(numa, ""),
    )

    devices = [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=0,
            name="P800 PCIe",
            uuid="XPU-0",
            appendix={"bdf": "0000:03:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=1,
            name="P800 PCIe",
            uuid="XPU-1",
            appendix={"bdf": "0000:03:01.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=2,
            name="P800 PCIe",
            uuid="XPU-2",
            appendix={"bdf": "0000:05:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=3,
            name="P800 PCIe",
            uuid="XPU-3",
            appendix={"bdf": "0000:18:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=4,
            name="P800 PCIe",
            uuid="XPU-4",
            appendix={"bdf": "0000:81:00.0", "numa": "1"},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=5,
            name="P800 PCIe",
            uuid="XPU-5",
            appendix=None,
        ),
    ]

    topo = KunlunxinDetector().get_topology(devices)
    assert topo is not None
    assert topo.manufacturer is ManufacturerEnum.KUNLUNXIN

    # Diagonal is always SELF (0), even when appendix/bdf is None.
    for i in range(len(devices)):
        assert topo.devices_distances[i][i] == TopologyDistanceEnum.SELF

    assert topo.devices_distances[0][1] == TopologyDistanceEnum.PIX
    assert topo.devices_distances[1][0] == TopologyDistanceEnum.PIX
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.PHB
    assert topo.devices_distances[0][3] == TopologyDistanceEnum.NODE
    assert topo.devices_distances[0][4] == TopologyDistanceEnum.SYS
    assert topo.devices_distances[0][5] == TopologyDistanceEnum.UNK
    assert topo.devices_distances[5][0] == TopologyDistanceEnum.UNK

    assert topo.devices_numa_affinities == ["0", "0", "0", "0", "1", ""]
    assert topo.devices_cpu_affinities == [
        "0-15",
        "0-15",
        "0-15",
        "0-15",
        "16-31",
        "",
    ]
    assert topo.appendices[0] == {
        "index": 0,
        "bdf": "0000:03:00.0",
        "uuid": "XPU-0",
        "name": "P800 PCIe",
    }
    assert topo.appendices[5] == {
        "index": 5,
        "bdf": None,
        "uuid": "XPU-5",
        "name": "P800 PCIe",
    }

    structured = topo.to_structured_dict()
    assert structured["manufacturer"] == "kunlunxin"
    assert structured["labels"][0] == ["SELF", "PIX", "PHB", "NODE", "SYS", "UNK"]
    assert structured["labels"][5][5] == "SELF"
    assert structured["devices"][0]["bdf"] == "0000:03:00.0"
