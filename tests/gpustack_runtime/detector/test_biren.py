from __future__ import annotations

from types import SimpleNamespace

import pytest

from gpustack_runtime import envs
from gpustack_runtime.detector import Device, ManufacturerEnum, biren
from gpustack_runtime.detector.__types__ import (
    _IDENTITY_CACHE,
    Detector,
    DeviceMemoryStatusEnum,
    TopologyDistanceEnum,
)
from gpustack_runtime.detector.biren import BirenDetector

_MIB = 1024 * 1024
_FIRST_UUID = "GPU-biren-0000-0000-0001"
_SECOND_UUID = "GPU-biren-0000-0000-0002"
_THIRD_UUID = "GPU-biren-0000-0000-0003"
_EXPECTED_MEMORY_UTILIZATION = 25.0
_EXPECTED_POWER_USED = 19.84


def _card_record(
    *,
    name: str | bytes = b"Birentech BR104",
    uuid: str = _FIRST_UUID,
    bdf: bytes = b"0000:03:00.0",
    node_id: int = 0,
    memory_total_mib: int = 32768,
    memory_used_mib: int = 4096,
    gpu_util: int = 45,
    temperature: int = 58,
    power_mw: int = 185_500,
    health: int = 0,
):
    return SimpleNamespace(
        name=name,
        uuid=uuid,
        bdf=bdf,
        node_id=node_id,
        memory_total_mib=memory_total_mib,
        memory_used_mib=memory_used_mib,
        gpu_util=gpu_util,
        temperature=temperature,
        power_mw=power_mw,
        health=health,
    )


class _FakePyBRML:
    BRMLError = biren.pybrml.BRMLError
    BRML_VALUE_NOT_AVAILABLE = biren.pybrml.BRML_VALUE_NOT_AVAILABLE
    BRML_TEMPERATURE_GPU = biren.pybrml.BRML_TEMPERATURE_GPU
    BRML_HEALTH_STATUS_OK = biren.pybrml.BRML_HEALTH_STATUS_OK
    BRML_HEALTH_STATUS_WARNING = biren.pybrml.BRML_HEALTH_STATUS_WARNING
    BRML_HEALTH_STATUS_CRITICAL_WARNING = (
        biren.pybrml.BRML_HEALTH_STATUS_CRITICAL_WARNING
    )
    BRML_HEALTH_STATUS_ERROR = biren.pybrml.BRML_HEALTH_STATUS_ERROR
    BRML_ERROR_TIMEOUT = biren.pybrml.BRML_ERROR_TIMEOUT
    BRML_ERROR_FILE_ERROR = biren.pybrml.BRML_ERROR_FILE_ERROR
    BRML_ERROR_INTERRUPT = biren.pybrml.BRML_ERROR_INTERRUPT
    BRML_ERROR_BUSY = biren.pybrml.BRML_ERROR_BUSY
    BRML_ERROR_IN_USE = biren.pybrml.BRML_ERROR_IN_USE
    BRML_ERROR_UNKNOWN = biren.pybrml.BRML_ERROR_UNKNOWN
    BRML_ERROR_INVALID_ARGUMENT = biren.pybrml.BRML_ERROR_INVALID_ARGUMENT
    BRML_ERROR_DRIVER_NOT_LOADED = biren.pybrml.BRML_ERROR_DRIVER_NOT_LOADED
    BRML_ERROR_NOT_SUPPORTED = biren.pybrml.BRML_ERROR_NOT_SUPPORTED

    def __init__(self, records=None, driver_version: str = "2.1.0"):
        self.records = (
            list(records)
            if records is not None
            else [
                _card_record(
                    name=b"Birentech BR104",
                    uuid=_FIRST_UUID,
                    bdf=b"0000:03:00.0",
                    node_id=2,
                    memory_total_mib=32768,
                    memory_used_mib=8192,
                    gpu_util=72,
                    temperature=61,
                    power_mw=210_500,
                    health=self.BRML_HEALTH_STATUS_OK,
                ),
                _card_record(
                    name=b"Biren BR100",
                    uuid=_SECOND_UUID,
                    bdf=b"0000:81:00.0",
                    node_id=5,
                    memory_total_mib=65536,
                    memory_used_mib=16384,
                    gpu_util=30,
                    temperature=54,
                    power_mw=305_000,
                    health=self.BRML_HEALTH_STATUS_WARNING,
                ),
            ]
        )
        self.driver_version = driver_version
        self.calls: list[tuple[str, int | None]] = []
        self.errors: dict[str | tuple[str, int], Exception] = {}

    def _check(self, name: str, handle: int | None = None) -> None:
        self.calls.append((name, handle))
        err = self.errors.get((name, handle), self.errors.get(name))
        if err is not None:
            raise err

    def brmlInit(self) -> None:
        self._check("brmlInit")

    def brmlSystemGetDriverVersion(self) -> str:
        self._check("brmlSystemGetDriverVersion")
        return self.driver_version

    def brmlDeviceGetCount(self) -> int:
        self._check("brmlDeviceGetCount")
        return len(self.records)

    def brmlDeviceGetHandleByIndex(self, index: int) -> int:
        self._check("brmlDeviceGetHandleByIndex", index)
        return index

    def brmlDeviceGetGpuInfo(self, handle: int):
        self._check("brmlDeviceGetGpuInfo", handle)
        return SimpleNamespace(name=self.records[handle].name)

    def brmlDeviceGetUUID(self, handle: int) -> str:
        self._check("brmlDeviceGetUUID", handle)
        return self.records[handle].uuid

    def brmlDeviceGetPciInfo(self, handle: int):
        self._check("brmlDeviceGetPciInfo", handle)
        return SimpleNamespace(busId=self.records[handle].bdf)

    def brmlDeviceGetNodeId(self, handle: int) -> int:
        self._check("brmlDeviceGetNodeId", handle)
        return self.records[handle].node_id

    def brmlDeviceGetMemoryInfo(self, handle: int):
        self._check("brmlDeviceGetMemoryInfo", handle)
        rec = self.records[handle]
        total = rec.memory_total_mib * _MIB
        used = rec.memory_used_mib * _MIB
        return SimpleNamespace(total=total, used=used, free=max(0, total - used))

    def brmlDeviceGetUtilizationRates(self, handle: int):
        self._check("brmlDeviceGetUtilizationRates", handle)
        return SimpleNamespace(gpu=self.records[handle].gpu_util, memory=0)

    def brmlDeviceGetTemperature(self, handle: int, sensor: int) -> int:
        self._check("brmlDeviceGetTemperature", handle)
        assert sensor == self.BRML_TEMPERATURE_GPU
        return self.records[handle].temperature

    def brmlDeviceGetPowerUsage(self, handle: int) -> int:
        self._check("brmlDeviceGetPowerUsage", handle)
        return self.records[handle].power_mw

    def brmlDeviceGetHealthStatus(self, handle: int) -> int:
        self._check("brmlDeviceGetHealthStatus", handle)
        return self.records[handle].health


def _create_sysfs_pci_device(
    sysfs_root,
    topo_path: str,
    bdf: str,
    *,
    pci_class: str = "0x030000",
    vendor: str = "0x1ee0",
    numa_node: int | None = 0,
    include_config: bool = True,
):
    real_dev = sysfs_root / "devices" / topo_path / bdf
    real_dev.mkdir(parents=True, exist_ok=True)
    (real_dev / "class").write_text(f"{pci_class}\n", encoding="utf-8")
    (real_dev / "vendor").write_text(f"{vendor}\n", encoding="utf-8")
    if include_config:
        (real_dev / "config").write_bytes(b"\xe0\x1e\x01\x00")
    if numa_node is not None:
        (real_dev / "numa_node").write_text(f"{numa_node}\n", encoding="utf-8")

    bus_dir = sysfs_root / "bus" / "pci" / "devices"
    bus_dir.mkdir(parents=True, exist_ok=True)
    (bus_dir / bdf).symlink_to(real_dev)


@pytest.fixture(autouse=True)
def _reset_caches():
    BirenDetector.is_supported.cache_clear()
    BirenDetector.detect_pci_devices.cache_clear()
    state = _IDENTITY_CACHE.state(ManufacturerEnum.BIREN)
    with state.condition:
        state.entry = None
        state.flight = None
    yield
    BirenDetector.is_supported.cache_clear()
    BirenDetector.detect_pci_devices.cache_clear()
    with state.condition:
        state.entry = None
        state.flight = None


@pytest.fixture
def fake_pybrml(monkeypatch):
    def _install(**kwargs) -> _FakePyBRML:
        fake = _FakePyBRML(**kwargs)
        monkeypatch.setattr(biren, "pybrml", fake)
        monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "Auto", raising=False)
        monkeypatch.setattr(
            envs,
            "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK",
            True,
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
        monkeypatch.setattr(biren, "get_numa_node_by_bdf", lambda _bdf: "0")
        return fake

    return _install


def test_detector_does_not_override_base_detect():
    assert BirenDetector.detect is Detector.detect
    assert type(BirenDetector()).detect is Detector.detect


def test_pci_precheck_positive_and_negative_sysfs_fixtures(tmp_path, monkeypatch):
    sysfs = tmp_path / "sys"
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:01:00.0",
        pci_class="0x030200",
        vendor="0x1ee0",
    )
    # Wrong vendor with non-empty config must not match.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:02:00.0",
        pci_class="0x030000",
        vendor="0x10de",
    )
    # Non-accelerator PCI class with Biren vendor and non-empty config must not match.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:03.0",
        "0000:03:00.0",
        pci_class="0x060400",
        vendor="0x1ee0",
    )
    # Missing config must not match.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:04.0",
        "0000:04:00.0",
        pci_class="0x030000",
        vendor="0x1ee0",
        include_config=False,
    )

    seen_calls = []
    real_get_pci = biren.get_pci_devices

    def _wrapped_get_pci(**kwargs):
        seen_calls.append(kwargs)
        return real_get_pci(**kwargs, sysfs_root=str(sysfs))

    monkeypatch.setattr(biren, "get_pci_devices", _wrapped_get_pci)
    devs = BirenDetector.detect_pci_devices()

    assert list(devs.keys()) == ["0000:01:00.0"]
    assert seen_calls == [{"vendor": "0x1ee0"}]

    # Negative sysfs fixture with only non-matching devices returns empty.
    neg_sysfs = tmp_path / "neg_sys"
    _create_sysfs_pci_device(
        neg_sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:02:00.0",
        pci_class="0x030000",
        vendor="0x10de",
    )
    BirenDetector.detect_pci_devices.cache_clear()
    monkeypatch.setattr(
        biren,
        "get_pci_devices",
        lambda **kwargs: real_get_pci(**kwargs, sysfs_root=str(neg_sysfs)),
    )
    assert BirenDetector.detect_pci_devices() == {}


def test_is_supported_respects_env_pci_and_init_errors(
    fake_pybrml,
    monkeypatch,
):
    fake = fake_pybrml()
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "nvidia", raising=False)
    assert BirenDetector.is_supported() is False
    assert fake.calls == []

    BirenDetector.is_supported.cache_clear()
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "biren", raising=False)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK",
        False,
        raising=False,
    )
    monkeypatch.setattr(BirenDetector, "detect_pci_devices", staticmethod(dict))
    assert BirenDetector.is_supported() is False
    assert fake.calls == []

    BirenDetector.is_supported.cache_clear()
    monkeypatch.setattr(
        BirenDetector,
        "detect_pci_devices",
        staticmethod(lambda: {"0000:01:00.0": object()}),
    )
    assert BirenDetector.is_supported() is True
    assert fake.calls == [("brmlInit", None)]

    BirenDetector.is_supported.cache_clear()
    fake.errors["brmlInit"] = fake.BRMLError(fake.BRML_ERROR_DRIVER_NOT_LOADED)
    assert BirenDetector.is_supported() is False


@pytest.mark.parametrize(
    "raw_name,expected",
    [
        (b"Birentech BR104", "BR104"),
        (b"Biren BR100", "BR100"),
        (b"Biren Birentech BR104", "BR104"),
        ("biren_BR104R", "BR104R"),
        (b"Biren\x00ignored", "Biren"),
        ("Biren", "Biren"),
        ("  Biren  ", "Biren"),
        (b"Birentech", "Birentech"),
    ],
)
def test_prefix_stripping_preserves_non_empty_name(
    fake_pybrml,
    raw_name,
    expected,
):
    fake_pybrml(records=[_card_record(name=raw_name)])

    devices = BirenDetector().detect_info()

    assert len(devices) == 1
    assert devices[0].name == expected


def test_detect_info_skips_invalid_cards_and_suppresses_driver_error(
    fake_pybrml,
    monkeypatch,
):
    fake = fake_pybrml(
        records=[
            _card_record(name=b"   ", uuid="u-empty-name", node_id=0),
            _card_record(name=b"Biren BR100", uuid="  ", node_id=1),
            _card_record(
                name=b"Biren BR100",
                uuid="u-zero-mem",
                node_id=2,
                memory_total_mib=0,
            ),
            _card_record(
                name=b"Birentech BR104",
                uuid=_FIRST_UUID,
                bdf=b"00000000:05:00.0",
                node_id=3,
            ),
        ],
    )
    fake.errors["brmlSystemGetDriverVersion"] = fake.BRMLError(
        fake.BRML_ERROR_NOT_SUPPORTED,
    )
    monkeypatch.setattr(biren, "get_numa_node_by_bdf", lambda _bdf: "")

    devices = BirenDetector().detect_info()

    assert len(devices) == 1
    dev = devices[0]
    assert dev.driver_version is None
    assert dev.index == 0
    assert dev.appendix == {"node_id": 3, "bdf": "0000:05:00.0"}
    assert "numa" not in dev.appendix


def test_detect_info_sorts_deterministically_and_honors_physical_index_priority(
    fake_pybrml,
    monkeypatch,
):
    fake_pybrml(
        records=[
            _card_record(
                uuid=_THIRD_UUID,
                bdf=b"0000:81:00.0",
                node_id=1,
            ),
            _card_record(
                uuid=_SECOND_UUID,
                bdf=b"0000:03:00.0",
                node_id=7,
            ),
            _card_record(
                uuid=_FIRST_UUID,
                bdf=b"03:00.0",
                node_id=4,
            ),
        ],
    )

    logical = BirenDetector().detect_info()
    assert [
        (d.index, d.appendix["node_id"], d.appendix["bdf"], d.uuid) for d in logical
    ] == [
        (0, 4, "0000:03:00.0", _FIRST_UUID),
        (1, 7, "0000:03:00.0", _SECOND_UUID),
        (2, 1, "0000:81:00.0", _THIRD_UUID),
    ]

    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY",
        True,
        raising=False,
    )
    physical = BirenDetector().detect_info()
    assert [(d.index, d.appendix["node_id"]) for d in physical] == [
        (4, 4),
        (7, 7),
        (1, 1),
    ]


def test_detect_info_rejects_duplicate_uuid_and_node_id(fake_pybrml):
    fake_pybrml(
        records=[
            _card_record(uuid=_FIRST_UUID, bdf=b"0000:01:00.0", node_id=0),
            _card_record(uuid=_FIRST_UUID, bdf=b"0000:02:00.0", node_id=1),
        ],
    )
    with pytest.raises(RuntimeError, match="Duplicate BRML device UUID"):
        BirenDetector().detect_info()

    fake_pybrml(
        records=[
            _card_record(uuid=_FIRST_UUID, bdf=b"0000:01:00.0", node_id=2),
            _card_record(uuid=_SECOND_UUID, bdf=b"0000:02:00.0", node_id=2),
        ],
    )
    with pytest.raises(RuntimeError, match="Duplicate BRML device node ID"):
        BirenDetector().detect_info()


@pytest.mark.parametrize(
    "err_code",
    [
        biren.pybrml.BRML_ERROR_TIMEOUT,
        biren.pybrml.BRML_ERROR_FILE_ERROR,
        biren.pybrml.BRML_ERROR_INTERRUPT,
        biren.pybrml.BRML_ERROR_BUSY,
        biren.pybrml.BRML_ERROR_IN_USE,
        biren.pybrml.BRML_ERROR_UNKNOWN,
    ],
)
def test_unqueryable_per_card_errors_are_skipped(fake_pybrml, err_code):
    fake = fake_pybrml()
    fake.errors[("brmlDeviceGetNodeId", 0)] = fake.BRMLError(err_code)

    devices = BirenDetector().detect_info()

    assert [d.uuid for d in devices] == [_SECOND_UUID]


def test_structural_per_card_error_is_reraised(fake_pybrml):
    fake = fake_pybrml()
    fake.errors[("brmlDeviceGetGpuInfo", 0)] = fake.BRMLError(
        fake.BRML_ERROR_INVALID_ARGUMENT,
    )

    with pytest.raises(biren.pybrml.BRMLError):
        BirenDetector().detect_info()


def test_detect_info_issues_no_usage_calls(fake_pybrml):
    fake = fake_pybrml()

    devices = BirenDetector().detect_info()

    assert len(devices) == 2
    called = {name for name, _ in fake.calls}
    assert called.isdisjoint(
        {
            "brmlDeviceGetUtilizationRates",
            "brmlDeviceGetTemperature",
            "brmlDeviceGetPowerUsage",
        },
    )
    assert devices[0].memory == 32768
    assert devices[0].memory_used == 0
    assert devices[0].cores_utilization == 0
    assert devices[0].temperature is None
    assert devices[0].power_used is None


def test_detect_usage_and_combined_conversions_and_sentinel_values(fake_pybrml):
    fake = fake_pybrml(
        records=[
            _card_record(
                uuid=_FIRST_UUID,
                bdf=b"0000:01:00.0",
                node_id=0,
                memory_total_mib=32768,
                memory_used_mib=8192,
                gpu_util=150,
                temperature=63,
                power_mw=19_840,
            ),
            _card_record(
                uuid=_SECOND_UUID,
                bdf=b"0000:02:00.0",
                node_id=1,
                memory_total_mib=16384,
                memory_used_mib=4096,
                gpu_util=0xFFFFFFFF,
                temperature=0xFFFFFFFF,
                power_mw=0xFFFFFFFF,
            ),
        ],
    )

    det = BirenDetector()
    info = det.detect_info()
    fake.calls.clear()
    refreshed = det.detect_usage(info)

    assert refreshed is info
    assert refreshed[0].memory_used == 8192
    assert refreshed[0].memory_utilization == _EXPECTED_MEMORY_UTILIZATION
    assert refreshed[0].cores_utilization == 100
    assert refreshed[0].temperature == 63
    assert refreshed[0].power_used == _EXPECTED_POWER_USED

    assert refreshed[1].memory_used == 4096
    assert refreshed[1].memory_utilization == _EXPECTED_MEMORY_UTILIZATION
    assert refreshed[1].cores_utilization == 0
    assert refreshed[1].temperature is None
    assert refreshed[1].power_used is None

    # Temperature/power BRMLError degrades to None.
    fake.errors[("brmlDeviceGetTemperature", 0)] = fake.BRMLError(
        fake.BRML_ERROR_NOT_SUPPORTED,
    )
    fake.errors[("brmlDeviceGetPowerUsage", 0)] = fake.BRMLError(
        fake.BRML_ERROR_NOT_SUPPORTED,
    )
    fake.records[0].gpu_util = fake.BRML_VALUE_NOT_AVAILABLE

    combined = det._detect_combined()
    assert combined[0].cores_utilization == 0
    assert combined[0].temperature is None
    assert combined[0].power_used is None

    # detect(usage=True) exercises _detect_combined on cold cache and detect_usage on warm cache.
    fake.calls.clear()
    cold = det.detect(usage=True)
    assert [d.uuid for d in cold] == [_FIRST_UUID, _SECOND_UUID]
    assert sum(1 for name, _ in fake.calls if name == "brmlDeviceGetCount") == 1

    fake.calls.clear()
    warm = det.detect(usage=True)
    assert len(warm) == 2
    assert sum(1 for name, _ in fake.calls if name == "brmlDeviceGetGpuInfo") == 0


def test_health_check_states_and_toggle(fake_pybrml, monkeypatch):
    fake = fake_pybrml(
        records=[
            _card_record(
                uuid="u-ok",
                bdf=b"0000:01:00.0",
                node_id=0,
                health=biren.pybrml.BRML_HEALTH_STATUS_OK,
            ),
            _card_record(
                uuid="u-warn",
                bdf=b"0000:02:00.0",
                node_id=1,
                health=biren.pybrml.BRML_HEALTH_STATUS_WARNING,
            ),
            _card_record(
                uuid="u-crit",
                bdf=b"0000:03:00.0",
                node_id=2,
                health=biren.pybrml.BRML_HEALTH_STATUS_CRITICAL_WARNING,
            ),
            _card_record(
                uuid="u-err",
                bdf=b"0000:04:00.0",
                node_id=3,
                health=biren.pybrml.BRML_HEALTH_STATUS_ERROR,
            ),
            _card_record(
                uuid="u-failopen",
                bdf=b"0000:05:00.0",
                node_id=4,
                health=0,
            ),
        ],
    )
    fake.errors[("brmlDeviceGetHealthStatus", 4)] = fake.BRMLError(
        fake.BRML_ERROR_NOT_SUPPORTED,
    )

    # Disabled by default -> all HEALTHY and brmlDeviceGetHealthStatus not called.
    disabled = BirenDetector().detect_info()
    assert [d.memory_status for d in disabled] == [DeviceMemoryStatusEnum.HEALTHY] * 5
    assert all(name != "brmlDeviceGetHealthStatus" for name, _ in fake.calls)

    # Enabled -> CRITICAL_WARNING and ERROR are UNHEALTHY; OK, WARNING, error fail-open -> HEALTHY.
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    enabled = BirenDetector().detect_info()
    assert [d.memory_status for d in enabled] == [
        DeviceMemoryStatusEnum.HEALTHY,
        DeviceMemoryStatusEnum.HEALTHY,
        DeviceMemoryStatusEnum.UNHEALTHY,
        DeviceMemoryStatusEnum.UNHEALTHY,
        DeviceMemoryStatusEnum.HEALTHY,
    ]

    # detect_usage also updates health when enabled.
    fake.records[0].health = biren.pybrml.BRML_HEALTH_STATUS_ERROR
    BirenDetector().detect_usage(enabled)
    assert enabled[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY


def test_get_topology_sysfs_distances_and_missing_bdfs(
    tmp_path,
    fake_pybrml,
    monkeypatch,
):
    fake_pybrml()
    sysfs = tmp_path / "sys"
    # 0000:03:00.0 & 0000:03:00.1 share switch (PIX)
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:00.0",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:00.1",
        numa_node=0,
    )
    # 0000:05:00.0 on same root, different host bridge (PHB)
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:05:00.0",
        numa_node=0,
    )
    # 0000:18:00.0 different root, same NUMA 0 (NODE)
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:17/0000:17:01.0",
        "0000:18:00.0",
        numa_node=0,
    )
    # 0000:81:00.0 different root, different NUMA 1 (SYS)
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:80/0000:80:01.0",
        "0000:81:00.0",
        numa_node=1,
    )

    real_load = biren._load_pci_devices_by_bdf
    load_calls = []

    def _wrapped_load(bdfs):
        load_calls.append(list(bdfs))
        return real_load(bdfs, sysfs_root=str(sysfs))

    monkeypatch.setattr(biren, "_load_pci_devices_by_bdf", _wrapped_load)
    monkeypatch.setattr(
        biren,
        "map_numa_node_to_cpu_affinity",
        lambda numa: {"0": "0-15", "1": "16-31"}.get(numa, ""),
    )

    devices = [
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=0,
            name="BR104",
            uuid="u0",
            appendix={"bdf": "0000:03:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=1,
            name="BR104",
            uuid="u1",
            appendix={"bdf": "03:00.1", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=2,
            name="BR104",
            uuid="u2",
            appendix={"bdf": "0000:05:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=3,
            name="BR104",
            uuid="u3",
            appendix={"bdf": "0000:18:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=4,
            name="BR100",
            uuid="u4",
            appendix={"bdf": "0000:81:00.0", "numa": "1"},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=5,
            name="BR100",
            uuid="u5",
            appendix=None,
        ),
    ]

    topo = BirenDetector().get_topology(devices)

    assert len(load_calls) == 1
    assert topo.devices_numa_affinities == ["0", "0", "0", "0", "1", ""]
    assert topo.devices_cpu_affinities == [
        "0-15",
        "0-15",
        "0-15",
        "0-15",
        "16-31",
        "",
    ]
    assert topo.appendices == [
        {"index": 0, "bdf": "0000:03:00.0", "uuid": "u0", "name": "BR104"},
        {"index": 1, "bdf": "0000:03:00.1", "uuid": "u1", "name": "BR104"},
        {"index": 2, "bdf": "0000:05:00.0", "uuid": "u2", "name": "BR104"},
        {"index": 3, "bdf": "0000:18:00.0", "uuid": "u3", "name": "BR104"},
        {"index": 4, "bdf": "0000:81:00.0", "uuid": "u4", "name": "BR100"},
        {"index": 5, "bdf": None, "uuid": "u5", "name": "BR100"},
    ]
    assert topo.devices_distances == [
        [0, 10, 30, 40, 50, 100],
        [10, 0, 30, 40, 50, 100],
        [30, 30, 0, 40, 50, 100],
        [40, 40, 40, 0, 50, 100],
        [50, 50, 50, 50, 0, 100],
        [100, 100, 100, 100, 100, 0],
    ]
    assert topo.devices_distances[5][5] == TopologyDistanceEnum.SELF

    structured = topo.to_structured_dict()
    assert structured["manufacturer"] == "biren"
    assert structured["labels"][0] == ["SELF", "PIX", "PHB", "NODE", "SYS", "UNK"]
    assert structured["devices"][5]["bdf"] is None


def test_get_topology_and_usage_handle_unsupported_and_empty(
    fake_pybrml,
    monkeypatch,
):
    fake_pybrml()
    det = BirenDetector()
    assert det.detect_usage([]) == []
    assert [d.uuid for d in det.detect_usage(None)] == [_FIRST_UUID, _SECOND_UUID]

    BirenDetector.is_supported.cache_clear()
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "nvidia", raising=False)
    assert det.detect_info() is None
    assert det.detect_usage() is None
    assert det._detect_combined() is None
    assert det.get_topology(None) is None


def test_detect_usage_marks_missing_or_timed_out_card_unhealthy(fake_pybrml):
    fake = fake_pybrml()
    det = BirenDetector()
    devices = det.detect_info()
    assert [d.memory_status for d in devices] == [
        DeviceMemoryStatusEnum.HEALTHY,
        DeviceMemoryStatusEnum.HEALTHY,
    ]

    # Card 0 remains queryable; card 1 times out during usage refresh.
    fake.errors[("brmlDeviceGetMemoryInfo", 1)] = fake.BRMLError(
        fake.BRML_ERROR_TIMEOUT,
    )
    refreshed = det.detect_usage(devices)

    by_uuid = {d.uuid: d for d in refreshed}
    assert by_uuid[_FIRST_UUID].memory_status == DeviceMemoryStatusEnum.HEALTHY
    assert by_uuid[_SECOND_UUID].memory_status == DeviceMemoryStatusEnum.UNHEALTHY

    # Card 1 disappears from enumeration completely and stays UNHEALTHY.
    fake.errors.clear()
    fake.records = [fake.records[0]]
    refreshed = det.detect_usage(devices)
    by_uuid = {d.uuid: d for d in refreshed}
    assert by_uuid[_FIRST_UUID].memory_status == DeviceMemoryStatusEnum.HEALTHY
    assert by_uuid[_SECOND_UUID].memory_status == DeviceMemoryStatusEnum.UNHEALTHY
