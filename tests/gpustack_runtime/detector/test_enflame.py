from __future__ import annotations as __future_annotations__

import logging
from types import SimpleNamespace

import pytest

from gpustack_runtime import envs
from gpustack_runtime.detector import (
    Detector,
    Device,
    DeviceMemoryStatusEnum,
    ManufacturerEnum,
    TopologyDistanceEnum,
    enflame,
)
from gpustack_runtime.detector.__types__ import _IDENTITY_CACHE
from gpustack_runtime.detector.__utils__ import byte_to_mebibyte
from gpustack_runtime.detector.enflame import EnflameDetector

_GIB = 1024**3
_EXPECTED_POWER_CAP = 300.0
_EXPECTED_POWER_CAP_D1 = 450.5
_EXPECTED_POWER_USED = 180.5
_EXPECTED_TEMP = 61.5
_EXPECTED_MEM_UTIL_25 = 25.0
_EXPECTED_MEM_UTIL_50 = 50.0


class _FakeEFMLError(Exception):
    def __init__(self, value: int):
        self.value = value
        super().__init__(f"EFML error {value}")


def _card(
    index: int,
    uuid: str = "uuid-0",
    *,
    name: bytes = b"Enflame GCU S60",
    sku: str = "Enflame GCU T20",
    domain_id: int = 0,
    bus_id: int = 0x25,
    dev_id: int = 0,
    func_id: int = 0,
    logic_id: int | None = None,
    dev_logic_id: int | None = None,
    mem_total_size: int = 32 * _GIB,
    mem_used: int = 4096,
    dtu_usage: float = 42.5,
    asic_temp: float = 55.25,
    pwr_capability: float = 300.0,
    cur_pwr_consumption: float = 125.5,
    health: bool = True,
    is_health: bool = True,
    ecc_sb: int = 0,
    ecc_db: int = 0,
):
    return SimpleNamespace(
        index=index,
        uuid=uuid,
        name=name,
        sku=sku,
        domain_id=domain_id,
        bus_id=bus_id,
        dev_id=dev_id,
        func_id=func_id,
        logic_id=index if logic_id is None else logic_id,
        dev_logic_id=dev_logic_id,
        mem_total_size=mem_total_size,
        mem_used=mem_used,
        dtu_usage=dtu_usage,
        asic_temp=asic_temp,
        pwr_capability=pwr_capability,
        cur_pwr_consumption=cur_pwr_consumption,
        health=health,
        is_health=is_health,
        ecc_sb=ecc_sb,
        ecc_db=ecc_db,
    )


class _FakePyefml:
    EFML_SUCCESS = 0
    EFML_ERROR_UNINITIALIZED = 1
    EFML_ERROR_INVALID_ARGUMENT = 2
    EFML_ERROR_NOT_SUPPORTED = 3
    EFML_ERROR_LIBRARY_NOT_FOUND = 4
    EFML_ERROR_DRIVER_NOT_LOADED = 6
    EFML_ERROR_FUNCTION_NOT_FOUND = 9
    EFML_ERROR_NO_DEVICE = 12
    EFML_ERROR_TIMEOUT = 253
    EFML_ERROR_FAIL = 254

    EFMLError = _FakeEFMLError

    def __init__(self, cards=None):
        self.cards = (
            list(cards)
            if cards is not None
            else [
                _card(0, "GCU-0000", bus_id=0x25, logic_id=0),
                _card(1, "0001", bus_id=0x26, logic_id=1),
            ]
        )
        self.calls: list[tuple[str, object]] = []
        self.errors: dict[object, Exception] = {}
        self.driver_version = "2.1.0"
        self.driver_access_point = "/sys/bus/pci/devices"

    def _call(self, name: str, arg: object = None):
        self.calls.append((name, arg))
        err = self.errors.get((name, arg), self.errors.get(name))
        if err is not None:
            raise err

    def EfmlInit(self, no_driver: bool = False):
        self._call("EfmlInit", no_driver)

    def EfmlGetDriverVer(self) -> str:
        self._call("EfmlGetDriverVer")
        return self.driver_version

    def EfmlGetDriverAccessPoint(self) -> str:
        self._call("EfmlGetDriverAccessPoint")
        return self.driver_access_point

    def EfmlGetDevCount(self) -> int:
        self._call("EfmlGetDevCount")
        return len(self.cards)

    def EfmlGetDevInfo(self, dev_idx: int):
        self._call("EfmlGetDevInfo", dev_idx)
        c = self.cards[dev_idx]
        return SimpleNamespace(
            name=c.name,
            vendor_id=0x1E36,
            device_id=0x0010,
            domain_id=c.domain_id,
            bus_id=c.bus_id,
            dev_id=c.dev_id,
            func_id=c.func_id,
            logic_id=c.logic_id,
        )

    def EfmlGetDevSKU(self, dev_idx: int) -> str:
        self._call("EfmlGetDevSKU", dev_idx)
        return self.cards[dev_idx].sku

    def EfmlGetDevUuid(self, dev_idx: int) -> str:
        self._call("EfmlGetDevUuid", dev_idx)
        return self.cards[dev_idx].uuid

    def EfmlGetDevLogicId(self, dev_idx: int) -> int:
        self._call("EfmlGetDevLogicId", dev_idx)
        c = self.cards[dev_idx]
        if c.dev_logic_id is None:
            return c.logic_id
        return c.dev_logic_id

    def EfmlGetDevMem(self, dev_idx: int):
        self._call("EfmlGetDevMem", dev_idx)
        c = self.cards[dev_idx]
        return SimpleNamespace(
            mem_total_size=c.mem_total_size,
            mem_used=c.mem_used,
        )

    def EfmlGetDevDtuUsage(self, dev_idx: int) -> float:
        self._call("EfmlGetDevDtuUsage", dev_idx)
        return self.cards[dev_idx].dtu_usage

    def EfmlGetDevTempV2(self, dev_idx: int):
        self._call("EfmlGetDevTempV2", dev_idx)
        return SimpleNamespace(cur_asic_temp=self.cards[dev_idx].asic_temp)

    def EfmlGetDevPwr(self, dev_idx: int):
        self._call("EfmlGetDevPwr", dev_idx)
        c = self.cards[dev_idx]
        return SimpleNamespace(
            pwr_capability=c.pwr_capability,
            cur_pwr_consumption=c.cur_pwr_consumption,
        )

    def EfmlGetDevHealth(self, dev_idx: int) -> bool:
        self._call("EfmlGetDevHealth", dev_idx)
        return self.cards[dev_idx].health

    def EfmlGetDevIsHealth(self, dev_idx: int) -> bool:
        self._call("EfmlGetDevIsHealth", dev_idx)
        return self.cards[dev_idx].is_health

    def EfmlGetDevEccStatus(self, dev_idx: int):
        self._call("EfmlGetDevEccStatus", dev_idx)
        c = self.cards[dev_idx]
        return SimpleNamespace(
            enabled=True,
            pending=False,
            pdblack=False,
            ecnt_sb=c.ecc_sb,
            ecnt_db=c.ecc_db,
        )


def _create_sysfs_pci_device(
    sysfs_root,
    topo_rel_path: str,
    bdf: str,
    *,
    pci_class: str = "0x120000",
    vendor: str = "0x1e36",
    numa_node: int | None = 0,
    include_config: bool = True,
    config_bytes: bytes = b"\x36\x1e\x10\x00" + b"\x00" * 60,
):
    real_dev = sysfs_root / "devices" / topo_rel_path / bdf
    real_dev.mkdir(parents=True, exist_ok=True)
    (real_dev / "class").write_text(f"{pci_class}\n", encoding="utf-8")
    (real_dev / "vendor").write_text(f"{vendor}\n", encoding="utf-8")
    if include_config:
        (real_dev / "config").write_bytes(config_bytes)
    if numa_node is not None:
        (real_dev / "numa_node").write_text(f"{numa_node}\n", encoding="utf-8")

    bus_devices = sysfs_root / "bus" / "pci" / "devices"
    bus_devices.mkdir(parents=True, exist_ok=True)
    link = bus_devices / bdf
    if link.exists() or link.is_symlink():
        link.unlink()
    link.symlink_to(real_dev)
    return real_dev


@pytest.fixture(autouse=True)
def _reset_caches():
    EnflameDetector.is_supported.cache_clear()
    EnflameDetector.detect_pci_devices.cache_clear()
    state = _IDENTITY_CACHE.state(ManufacturerEnum.ENFLAME)
    with state.condition:
        state.entry = None
        state.flight = None
    yield
    EnflameDetector.is_supported.cache_clear()
    EnflameDetector.detect_pci_devices.cache_clear()
    with state.condition:
        state.entry = None
        state.flight = None


@pytest.fixture
def fake_pyefml(monkeypatch, tmp_path):
    def _install(cards=None, *, access_point=None):
        fake = _FakePyefml(cards)
        fake.driver_access_point = (
            str(tmp_path / "sys" / "bus" / "pci" / "devices")
            if access_point is None
            else access_point
        )
        monkeypatch.setattr(enflame, "pyefml", fake)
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
        monkeypatch.setattr(enflame, "get_numa_node_by_bdf", lambda _bdf: "0")
        return fake

    return _install


# --------------------------------------------------------------------------- #
# Contract & PCI pre-check                                                    #
# --------------------------------------------------------------------------- #


def test_does_not_override_detector_detect():
    det = EnflameDetector()
    assert type(det).detect is Detector.detect
    assert EnflameDetector.detect is Detector.detect


def test_detect_pci_devices_positive_and_negative(monkeypatch, tmp_path):
    sysfs = tmp_path / "sys"
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:25:00.0",
        pci_class="0x120000",
        vendor="0x1e36",
    )
    # Non-Enflame vendor (e.g. NVIDIA) must be excluded.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:26:00.0",
        pci_class="0x030200",
        vendor="0x10de",
    )
    # Enflame vendor with bridge class (not in default class prefixes) must be excluded.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:03.0",
        "0000:27:00.0",
        pci_class="0x060400",
        vendor="0x1e36",
    )
    # Enflame vendor with empty config must be excluded.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:04.0",
        "0000:28:00.0",
        pci_class="0x120000",
        vendor="0x1e36",
        config_bytes=b"",
    )

    real_get_pci_devices = enflame.get_pci_devices
    seen_kwargs = []

    def _spy_get_pci_devices(**kwargs):
        seen_kwargs.append(kwargs)
        return real_get_pci_devices(sysfs_root=str(sysfs), **kwargs)

    monkeypatch.setattr(enflame, "get_pci_devices", _spy_get_pci_devices)

    found = EnflameDetector.detect_pci_devices()
    assert seen_kwargs == [{"vendor": "0x1e36"}]
    assert list(found.keys()) == ["0000:25:00.0"]
    assert found["0000:25:00.0"].vendor == "0x1e36"


def test_is_supported_checks_pci_env_and_init(monkeypatch, tmp_path):
    sysfs = tmp_path / "sys"
    # Negative sysfs fixture with non-empty config for non-Enflame device.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:25:00.0",
        pci_class="0x030000",
        vendor="0x8086",
    )
    orig_get_pci = __import__(
        "gpustack_runtime.detector.__utils__",
        fromlist=["get_pci_devices"],
    ).get_pci_devices
    monkeypatch.setattr(
        enflame,
        "get_pci_devices",
        lambda **kwargs: orig_get_pci(sysfs_root=str(sysfs), **kwargs),
    )

    fake = _FakePyefml()
    monkeypatch.setattr(enflame, "pyefml", fake)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "Auto", raising=False)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK",
        False,
        raising=False,
    )

    assert EnflameDetector.is_supported() is False
    assert fake.calls == []

    # Add an Enflame device and clear cache -> EfmlInit(False) succeeds.
    EnflameDetector.is_supported.cache_clear()
    EnflameDetector.detect_pci_devices.cache_clear()
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:26:00.0",
        pci_class="0x120000",
        vendor="0x1e36",
    )
    assert EnflameDetector.is_supported() is True
    assert fake.calls == [("EfmlInit", False)]

    # Env var disabling Enflame returns False.
    EnflameDetector.is_supported.cache_clear()
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "nvidia", raising=False)
    assert EnflameDetector.is_supported() is False

    # EfmlInit failure logs at debug and returns False.
    EnflameDetector.is_supported.cache_clear()
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", "enflame", raising=False)
    fake.errors["EfmlInit"] = _FakeEFMLError(_FakePyefml.EFML_ERROR_DRIVER_NOT_LOADED)
    assert EnflameDetector.is_supported() is False


# --------------------------------------------------------------------------- #
# Name/UUID normalization, sysfs minor resolution, sorting, error handling    #
# --------------------------------------------------------------------------- #


def test_detect_info_sku_prefix_uuid_and_units(fake_pyefml, tmp_path):
    cards = [
        _card(
            0,
            uuid="  abc-123  ",
            name=b"Enflame Fallback Name",
            sku="  Enflame Enflame GCU S60  ",
            bus_id=0x25,
            logic_id=0,
            mem_total_size=32 * _GIB,
            mem_used=9999,
            pwr_capability=300.0,
        ),
        _card(
            1,
            uuid="GCU-already-prefixed",
            name=b"Enflame T20",
            sku="",
            bus_id=0x26,
            logic_id=3,
            dev_logic_id=4,
            mem_total_size=64 * _GIB,
            pwr_capability=450.5,
        ),
    ]
    fake = fake_pyefml(cards)

    # Create sysfs minor entry for card 0 (minor 7); leave card 1 absent (ENOENT -> logic_id 4).
    dev_file = (
        tmp_path
        / "sys"
        / "bus"
        / "pci"
        / "devices"
        / "0000:25:00.0"
        / "enflame"
        / "gcu0"
        / "dev"
    )
    dev_file.parent.mkdir(parents=True, exist_ok=True)
    dev_file.write_text("243:7\n", encoding="utf-8")

    devices = EnflameDetector().detect_info()
    assert devices is not None
    assert len(devices) == 2

    assert ("EfmlInit", False) in fake.calls
    assert not any(
        name in ("EfmlGetDevDtuUsage", "EfmlGetDevTempV2") for name, _ in fake.calls
    )

    d0, d1 = devices
    assert d0.manufacturer is ManufacturerEnum.ENFLAME
    assert d0.index == 0
    assert d0.name == "GCU S60"
    assert d0.uuid == "GCU-abc-123"
    assert d0.driver_version == "2.1.0"
    assert d0.memory == 32768
    assert d0.memory_used == 0
    assert d0.cores_utilization == 0
    assert d0.memory_utilization == 0
    assert d0.temperature is None
    assert d0.power == _EXPECTED_POWER_CAP
    assert d0.power_used is None
    assert d0.appendix == {
        "minor_number": 7,
        "logic_id": 0,
        "bdf": "0000:25:00.0",
        "numa": "0",
    }

    assert d1.index == 1
    assert d1.name == "T20"
    assert d1.uuid == "GCU-already-prefixed"
    assert d1.memory == 65536
    assert d1.power == _EXPECTED_POWER_CAP_D1
    assert d1.appendix == {
        "minor_number": 4,
        "logic_id": 4,
        "bdf": "0000:26:00.0",
        "numa": "0",
    }


@pytest.mark.parametrize(
    "sku, info_name, expected",
    [
        ("Enflame_S60", b"ignored", "S60"),
        ("ENFLAME-i20", b"ignored", "i20"),
        ("Enflame ", b"Enflame Fallback", "Enflame "),  # handled via fallback? wait:
    ],
)
def test_name_normalization_cases(fake_pyefml, sku, info_name, expected):
    # When sku is "Enflame ", stripping leaves empty -> keeps "Enflame",
    # then strip() makes it "Enflame".
    cards = [_card(0, sku=sku, name=info_name)]
    fake_pyefml(cards)
    devices = EnflameDetector().detect_info()
    assert len(devices) == 1
    if sku == "Enflame ":
        assert devices[0].name == "Enflame"
    else:
        assert devices[0].name == expected


@pytest.mark.parametrize(
    "err_code",
    [
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
        _FakePyefml.EFML_ERROR_FUNCTION_NOT_FOUND,
    ],
)
def test_sku_unsupported_falls_back_to_info_name(fake_pyefml, err_code):
    fake = fake_pyefml([_card(0, name=b"Enflame i20", sku="unused")])
    fake.errors["EfmlGetDevSKU"] = _FakeEFMLError(err_code)

    devices = EnflameDetector().detect_info()
    assert [d.name for d in devices] == ["i20"]


def test_driver_access_point_and_driver_ver_fallback(fake_pyefml, monkeypatch):
    fake = fake_pyefml([_card(0, logic_id=2)])
    fake.errors["EfmlGetDriverVer"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
    )
    fake.errors["EfmlGetDriverAccessPoint"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_FUNCTION_NOT_FOUND,
    )

    real_read_sysfs = enflame._read_sysfs_dev_entry
    seen_paths: list[str] = []

    def _spy_read(path):
        seen_paths.append(str(path))
        return real_read_sysfs(path)

    monkeypatch.setattr(enflame, "_read_sysfs_dev_entry", _spy_read)

    devices = EnflameDetector().detect_info()
    assert len(devices) == 1
    assert devices[0].driver_version is None
    assert devices[0].appendix["minor_number"] == 2
    assert seen_paths == ["/sys/bus/pci/devices/0000:25:00.0/enflame/gcu2/dev"]


def test_whitespace_driver_access_point_falls_back_to_default(
    fake_pyefml,
    monkeypatch,
):
    fake_pyefml([_card(0, logic_id=3)], access_point="   \n ")
    seen_paths: list[str] = []

    def _fake_read(path):
        seen_paths.append(str(path))
        raise FileNotFoundError(path)

    monkeypatch.setattr(enflame, "_read_sysfs_dev_entry", _fake_read)

    devices = EnflameDetector().detect_info()
    assert devices[0].appendix["minor_number"] == 3
    assert seen_paths == ["/sys/bus/pci/devices/0000:25:00.0/enflame/gcu3/dev"]


@pytest.mark.parametrize(
    "content",
    [
        "bad",
        "243:",
        ":5",
        "-1:5",
        "243:-5",
        "243:1:2",
        "",
        "   ",
    ],
)
def test_malformed_sysfs_dev_skips_card(fake_pyefml, tmp_path, caplog, content):
    caplog.set_level(logging.DEBUG, logger=enflame.__name__)
    fake_pyefml(
        [_card(0, bus_id=0x25, logic_id=0), _card(1, "GCU-1", bus_id=0x26, logic_id=1)],
    )

    dev_file = (
        tmp_path
        / "sys"
        / "bus"
        / "pci"
        / "devices"
        / "0000:25:00.0"
        / "enflame"
        / "gcu0"
        / "dev"
    )
    dev_file.parent.mkdir(parents=True, exist_ok=True)
    dev_file.write_text(content, encoding="utf-8")

    devices = EnflameDetector().detect_info()
    assert [d.uuid for d in devices] == ["GCU-1"]


def test_non_enoent_sysfs_read_error_skips_card(
    fake_pyefml,
    monkeypatch,
    caplog,
):
    caplog.set_level(logging.DEBUG, logger=enflame.__name__)
    fake_pyefml(
        [_card(0, bus_id=0x25, logic_id=0), _card(1, "GCU-1", bus_id=0x26, logic_id=1)],
    )

    def _fake_read(path):
        if "0000:25:00.0" in str(path):
            msg = "permission denied"
            raise PermissionError(msg)
        raise FileNotFoundError(path)

    monkeypatch.setattr(enflame, "_read_sysfs_dev_entry", _fake_read)

    devices = EnflameDetector().detect_info()
    assert [d.uuid for d in devices] == ["GCU-1"]


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"sku": "", "name": b""},
        {"uuid": "   "},
        {"mem_total_size": 0},
        {"mem_total_size": 512 * 1024},  # < 1 MiB -> byte_to_mebibyte == 0
    ],
)
def test_invalid_card_identity_is_skipped(fake_pyefml, bad_kwargs):
    fake_pyefml([_card(0, **bad_kwargs), _card(1, uuid="GCU-valid", bus_id=0x26)])
    devices = EnflameDetector().detect_info()
    assert [d.uuid for d in devices] == ["GCU-valid"]


def test_duplicate_uuid_is_rejected(fake_pyefml):
    fake_pyefml(
        [_card(0, uuid="dup", bus_id=0x25), _card(1, uuid="GCU-dup", bus_id=0x26)],
    )
    with pytest.raises(RuntimeError, match="Duplicate EFML device UUID"):
        EnflameDetector().detect_info()


def test_duplicate_minor_is_rejected(fake_pyefml):
    fake_pyefml(
        [
            _card(0, uuid="GCU-0", bus_id=0x25, logic_id=5),
            _card(1, uuid="GCU-1", bus_id=0x26, logic_id=5),
        ],
    )
    with pytest.raises(RuntimeError, match="Duplicate EFML physical minor"):
        EnflameDetector().detect_info()


def test_deterministic_sorting_and_physical_index_priority(fake_pyefml, monkeypatch):
    cards = [
        _card(0, uuid="GCU-c", bus_id=0x30, logic_id=7),
        _card(1, uuid="GCU-b", bus_id=0x20, logic_id=5),
        _card(2, uuid="GCU-a", bus_id=0x20, logic_id=2),
    ]
    fake_pyefml(cards)

    devices = EnflameDetector().detect_info()
    assert [
        (d.index, d.appendix["bdf"], d.appendix["minor_number"], d.uuid)
        for d in devices
    ] == [
        (0, "0000:20:00.0", 2, "GCU-a"),
        (1, "0000:20:00.0", 5, "GCU-b"),
        (2, "0000:30:00.0", 7, "GCU-c"),
    ]

    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY",
        True,
        raising=False,
    )
    devices_phys = EnflameDetector().detect_info()
    assert [d.index for d in devices_phys] == [2, 5, 7]


@pytest.mark.parametrize(
    "err_code",
    [
        _FakePyefml.EFML_ERROR_TIMEOUT,
        _FakePyefml.EFML_ERROR_FAIL,
    ],
)
def test_unqueryable_per_card_error_skips_card(fake_pyefml, err_code):
    fake = fake_pyefml(
        [_card(0, uuid="GCU-0", bus_id=0x25), _card(1, uuid="GCU-1", bus_id=0x26)],
    )
    fake.errors[("EfmlGetDevMem", 0)] = _FakeEFMLError(err_code)

    devices = EnflameDetector().detect_info()
    assert [d.uuid for d in devices] == ["GCU-1"]


def test_structural_per_card_error_is_not_swallowed(fake_pyefml):
    fake = fake_pyefml([_card(0, uuid="GCU-0")])
    fake.errors[("EfmlGetDevMem", 0)] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_INVALID_ARGUMENT,
    )

    with pytest.raises(_FakeEFMLError) as exc_info:
        EnflameDetector().detect_info()
    assert exc_info.value.value == _FakePyefml.EFML_ERROR_INVALID_ARGUMENT


# --------------------------------------------------------------------------- #
# Usage, mixed memory units, DTU clamping, power, temperature                 #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "raw_util, expected_util",
    [
        (float("nan"), 0),
        (float("inf"), 0),
        (float("-inf"), 0),
        (-5.0, 0),
        (0.0, 0),
        (67.6, 68),
        (100.0, 100),
        (125.4, 100),
    ],
)
def test_usage_dtu_clamping_and_mixed_memory_units(
    fake_pyefml,
    raw_util,
    expected_util,
):
    cards = [
        _card(
            0,
            uuid="GCU-0",
            mem_total_size=32 * _GIB,  # bytes -> 32768 MiB
            mem_used=8192,  # MiB as reported by efml.h
            dtu_usage=raw_util,
            asic_temp=61.5,
            pwr_capability=300.0,
            cur_pwr_consumption=180.5,
        ),
    ]
    fake_pyefml(cards)

    devices = EnflameDetector()._detect_combined()
    assert len(devices) == 1
    d = devices[0]
    assert d.memory == byte_to_mebibyte(32 * _GIB) == 32768
    assert d.memory_used == 8192
    assert d.memory_utilization == _EXPECTED_MEM_UTIL_25
    assert d.cores_utilization == expected_util
    assert d.temperature == _EXPECTED_TEMP
    assert d.power == _EXPECTED_POWER_CAP
    assert d.power_used == _EXPECTED_POWER_USED


def test_usage_ignores_invalid_temp_and_power(fake_pyefml):
    cards = [
        _card(
            0,
            uuid="GCU-0",
            asic_temp=float("nan"),
            pwr_capability=-10.0,
            cur_pwr_consumption=float("inf"),
        ),
        _card(
            1,
            uuid="GCU-1",
            bus_id=0x26,
            asic_temp=float("-inf"),
            pwr_capability=float("nan"),
            cur_pwr_consumption=-1.0,
        ),
    ]
    fake_pyefml(cards)

    devices = EnflameDetector().detect_usage()
    assert len(devices) == 2
    for d in devices:
        assert d.temperature is None
        assert d.power is None
        assert d.power_used is None


def test_usage_suppresses_temp_and_power_efml_errors(fake_pyefml):
    fake = fake_pyefml([_card(0, uuid="GCU-0")])
    fake.errors["EfmlGetDevTempV2"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
    )
    fake.errors["EfmlGetDevPwr"] = _FakeEFMLError(_FakePyefml.EFML_ERROR_NOT_SUPPORTED)

    devices = EnflameDetector().detect_usage()
    assert len(devices) == 1
    assert devices[0].temperature is None
    assert devices[0].power is None
    assert devices[0].power_used is None


def test_detect_usage_merges_into_existing_devices_and_skips_timeout(fake_pyefml):
    fake = fake_pyefml(
        [
            _card(0, uuid="GCU-0", bus_id=0x25, mem_used=1024, dtu_usage=10.0),
            _card(1, uuid="GCU-1", bus_id=0x26, mem_used=2048, dtu_usage=20.0),
        ],
    )
    det = EnflameDetector()
    devices = det.detect_info()
    assert [d.memory_used for d in devices] == [0, 0]

    fake.cards[1].mem_used = 16384
    fake.cards[1].dtu_usage = 88.2
    fake.errors[("EfmlGetDevDtuUsage", 0)] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_TIMEOUT,
    )

    merged = det.detect_usage(devices)
    assert merged is devices
    assert devices[0].memory_used == 0
    assert devices[1].memory_used == 16384
    assert devices[1].memory_utilization == _EXPECTED_MEM_UTIL_50
    assert devices[1].cores_utilization == 88


def test_detect_composes_combined_and_caches_identity(fake_pyefml):
    fake = fake_pyefml([_card(0, uuid="GCU-0", mem_used=4096, dtu_usage=75.0)])
    det = EnflameDetector()

    with_usage = det.detect(usage=True)
    assert with_usage[0].memory_used == 4096
    assert with_usage[0].cores_utilization == 75
    assert [name for name, _ in fake.calls].count("EfmlGetDevCount") == 1

    fake.calls.clear()
    without_usage = det.detect(usage=False)
    assert without_usage[0].memory_used == 0
    assert without_usage[0].cores_utilization == 0
    assert without_usage[0].temperature is None
    assert without_usage[0].power_used is None
    assert fake.calls == []


# --------------------------------------------------------------------------- #
# 3-step health check fallback                                                #
# --------------------------------------------------------------------------- #


def test_health_check_disabled_by_default(fake_pyefml):
    fake = fake_pyefml([_card(0, health=False, is_health=False, ecc_db=5)])
    devices = EnflameDetector().detect_info()
    assert devices[0].memory_status is DeviceMemoryStatusEnum.HEALTHY
    assert not any(
        name in ("EfmlGetDevHealth", "EfmlGetDevIsHealth", "EfmlGetDevEccStatus")
        for name, _ in fake.calls
    )


def test_health_check_step1_dev_health(fake_pyefml, monkeypatch):
    fake = fake_pyefml([_card(0, health=False, is_health=True, ecc_db=0)])
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )

    devices = EnflameDetector().detect_info()
    assert devices[0].memory_status is DeviceMemoryStatusEnum.UNHEALTHY
    assert [name for name, _ in fake.calls if "Health" in name or "Ecc" in name] == [
        "EfmlGetDevHealth",
    ]


def test_health_check_step1_non_unsupported_error_fails_open_without_fallback(
    fake_pyefml,
    monkeypatch,
):
    fake = fake_pyefml([_card(0, is_health=False, ecc_db=5)])
    fake.errors["EfmlGetDevHealth"] = _FakeEFMLError(_FakePyefml.EFML_ERROR_TIMEOUT)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )

    devices = EnflameDetector().detect_info()
    assert devices[0].memory_status is DeviceMemoryStatusEnum.HEALTHY
    assert [name for name, _ in fake.calls if "Health" in name or "Ecc" in name] == [
        "EfmlGetDevHealth",
    ]


@pytest.mark.parametrize(
    "unsupported_err",
    [
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
        _FakePyefml.EFML_ERROR_FUNCTION_NOT_FOUND,
    ],
)
def test_health_check_step2_is_health_fallback(
    fake_pyefml,
    monkeypatch,
    unsupported_err,
):
    fake = fake_pyefml([_card(0, is_health=False, ecc_db=0)])
    fake.errors["EfmlGetDevHealth"] = _FakeEFMLError(unsupported_err)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )

    devices = EnflameDetector().detect_info()
    assert devices[0].memory_status is DeviceMemoryStatusEnum.UNHEALTHY
    assert [name for name, _ in fake.calls if "Health" in name or "Ecc" in name] == [
        "EfmlGetDevHealth",
        "EfmlGetDevIsHealth",
    ]


def test_health_check_step2_non_unsupported_error_fails_open_without_ecc(
    fake_pyefml,
    monkeypatch,
):
    fake = fake_pyefml([_card(0, ecc_db=5)])
    fake.errors["EfmlGetDevHealth"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
    )
    fake.errors["EfmlGetDevIsHealth"] = _FakeEFMLError(_FakePyefml.EFML_ERROR_FAIL)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )

    devices = EnflameDetector().detect_info()
    assert devices[0].memory_status is DeviceMemoryStatusEnum.HEALTHY
    assert [name for name, _ in fake.calls if "Health" in name or "Ecc" in name] == [
        "EfmlGetDevHealth",
        "EfmlGetDevIsHealth",
    ]


@pytest.mark.parametrize(
    "ecc_sb, ecc_db, expected",
    [
        (10, 0, DeviceMemoryStatusEnum.HEALTHY),
        (0, 1, DeviceMemoryStatusEnum.UNHEALTHY),
    ],
)
def test_health_check_step3_ecc_fallback(
    fake_pyefml,
    monkeypatch,
    ecc_sb,
    ecc_db,
    expected,
):
    fake = fake_pyefml([_card(0, ecc_sb=ecc_sb, ecc_db=ecc_db)])
    fake.errors["EfmlGetDevHealth"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
    )
    fake.errors["EfmlGetDevIsHealth"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_FUNCTION_NOT_FOUND,
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )

    devices = EnflameDetector().detect_info()
    assert devices[0].memory_status is expected
    assert [name for name, _ in fake.calls if "Health" in name or "Ecc" in name] == [
        "EfmlGetDevHealth",
        "EfmlGetDevIsHealth",
        "EfmlGetDevEccStatus",
    ]


def test_health_check_step3_ecc_error_fails_open(fake_pyefml, monkeypatch):
    fake = fake_pyefml([_card(0)])
    fake.errors["EfmlGetDevHealth"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
    )
    fake.errors["EfmlGetDevIsHealth"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
    )
    fake.errors["EfmlGetDevEccStatus"] = _FakeEFMLError(
        _FakePyefml.EFML_ERROR_NOT_SUPPORTED,
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )

    devices = EnflameDetector().detect_info()
    assert devices[0].memory_status is DeviceMemoryStatusEnum.HEALTHY


# --------------------------------------------------------------------------- #
# Sysfs PCIe topology                                                         #
# --------------------------------------------------------------------------- #


def test_get_topology_pcie_levels_and_null_bdf(monkeypatch, tmp_path):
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
        "0000:03:00.1",
        numa_node=0,
    )
    # 0000:04:00.0 is behind a sibling bridge under the same switch -> PXB.
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:01.0",
        "0000:04:00.0",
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

    orig_load = __import__(
        "gpustack_runtime.detector.__utils__",
        fromlist=["_load_pci_devices_by_bdf"],
    )._load_pci_devices_by_bdf
    orig_dist = __import__(
        "gpustack_runtime.detector.__utils__",
        fromlist=["get_pci_device_distance"],
    ).get_pci_device_distance

    load_calls = []

    def _spy_load(bdfs, _sysfs_root="/sys"):
        load_calls.append(bdfs)
        return orig_load(bdfs, sysfs_root=str(sysfs))

    monkeypatch.setattr(enflame, "_load_pci_devices_by_bdf", _spy_load)
    monkeypatch.setattr(
        enflame,
        "get_pci_device_distance",
        lambda a, b, pci_devices=None: orig_dist(
            a,
            b,
            pci_devices=pci_devices,
            sysfs_root=str(sysfs),
        ),
    )
    monkeypatch.setattr(
        enflame,
        "map_numa_node_to_cpu_affinity",
        lambda numa: {"0": "0-15", "1": "16-31"}.get(numa, ""),
    )

    devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="GCU S60",
            uuid="GCU-0",
            appendix={"bdf": "0000:03:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=1,
            name="GCU S60",
            uuid="GCU-1",
            appendix={"bdf": "0000:03:00.1", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=2,
            name="GCU S60",
            uuid="GCU-2",
            appendix={"bdf": "0000:04:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=3,
            name="GCU S60",
            uuid="GCU-3",
            appendix={"bdf": "0000:05:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=4,
            name="GCU S60",
            uuid="GCU-4",
            appendix={"bdf": "0000:18:00.0", "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=5,
            name="GCU S60",
            uuid="GCU-5",
            appendix={"bdf": "0000:81:00.0", "numa": "1"},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=6,
            name="GCU S60",
            uuid="GCU-6",
            appendix=None,
        ),
    ]

    topo = EnflameDetector().get_topology(devices)
    assert topo is not None
    assert len(load_calls) == 1
    assert topo.manufacturer is ManufacturerEnum.ENFLAME

    for i in range(len(devices)):
        assert topo.devices_distances[i][i] == TopologyDistanceEnum.SELF

    assert topo.devices_distances[0][1] == TopologyDistanceEnum.PIX
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.PXB
    assert topo.devices_distances[0][3] == TopologyDistanceEnum.PHB
    assert topo.devices_distances[0][4] == TopologyDistanceEnum.NODE
    assert topo.devices_distances[0][5] == TopologyDistanceEnum.SYS
    assert topo.devices_distances[0][6] == TopologyDistanceEnum.UNK
    assert topo.devices_distances[1][0] == TopologyDistanceEnum.PIX
    assert topo.devices_distances[6][0] == TopologyDistanceEnum.UNK

    assert topo.devices_numa_affinities == ["0", "0", "0", "0", "0", "1", ""]
    assert topo.devices_cpu_affinities == [
        "0-15",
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
        "uuid": "GCU-0",
        "name": "GCU S60",
    }
    assert topo.appendices[6] == {
        "index": 6,
        "uuid": "GCU-6",
        "name": "GCU S60",
    }

    structured = topo.to_structured_dict()
    assert structured["manufacturer"] == "enflame"
    assert structured["labels"][0][1] == "PIX"
    assert structured["labels"][0][2] == "PXB"
    assert structured["labels"][0][3] == "PHB"
    assert structured["labels"][0][4] == "NODE"
    assert structured["labels"][0][5] == "SYS"
    assert structured["labels"][0][6] == "UNK"
    assert structured["labels"][6][6] == "SELF"
    assert [0, 5] in structured["cross_cpu_pairs"]


def test_get_topology_calls_detect_info_when_devices_none(fake_pyefml, monkeypatch):
    fake_pyefml()
    det = EnflameDetector()
    monkeypatch.setattr(det, "detect_info", lambda: None)
    assert det.get_topology(None) is None


def test_detect_usage_empty_and_duplicate_uuid(fake_pyefml):
    fake_pyefml()
    det = EnflameDetector()
    assert det.detect_usage([]) == []

    devices = det.detect_info()
    fake_pyefml([_card(0, uuid="dup"), _card(1, uuid="GCU-dup", bus_id=0x26)])
    with pytest.raises(RuntimeError, match="Duplicate EFML device UUID"):
        det.detect_usage(devices)


def test_detect_usage_marks_missing_or_timed_out_card_unhealthy(fake_pyefml):
    fake = fake_pyefml(
        [
            _card(0, uuid="GCU-0", bus_id=0x25, logic_id=0),
            _card(1, uuid="GCU-1", bus_id=0x26, logic_id=1),
        ],
    )
    det = EnflameDetector()
    devices = det.detect_info()
    assert [d.memory_status for d in devices] == [
        DeviceMemoryStatusEnum.HEALTHY,
        DeviceMemoryStatusEnum.HEALTHY,
    ]

    # Card 1 times out during usage refresh and must transition to UNHEALTHY.
    fake.errors[("EfmlGetDevMem", 1)] = _FakeEFMLError(_FakePyefml.EFML_ERROR_TIMEOUT)
    refreshed = det.detect_usage(devices)

    by_uuid = {d.uuid: d for d in refreshed}
    assert by_uuid["GCU-0"].memory_status == DeviceMemoryStatusEnum.HEALTHY
    assert by_uuid["GCU-1"].memory_status == DeviceMemoryStatusEnum.UNHEALTHY

    # Card 1 disappears from enumeration completely and stays UNHEALTHY.
    fake.errors.clear()
    fake.cards = [fake.cards[0]]
    refreshed = det.detect_usage(devices)
    by_uuid = {d.uuid: d for d in refreshed}
    assert by_uuid["GCU-0"].memory_status == DeviceMemoryStatusEnum.HEALTHY
    assert by_uuid["GCU-1"].memory_status == DeviceMemoryStatusEnum.UNHEALTHY
