from __future__ import annotations as __future_annotations__

import ctypes
import importlib
import importlib.util
import sys
from dataclasses import dataclass, field
from types import SimpleNamespace

import pytest

from gpustack_runtime import detector as detector_mod
from gpustack_runtime.deployer.cdi import intel as cdi_intel
from gpustack_runtime.deployer.cdi.__types__ import ConfigDeviceNode
from gpustack_runtime.detector import (
    Device,
    DeviceMemoryStatusEnum,
    ManufacturerEnum,
    intel,
)
from gpustack_runtime.detector import pyzes as pyzes_mod
from gpustack_runtime.detector.__utils__ import PCIDevice

_DETECT_PCI_DEVICES = intel.IntelDetector.detect_pci_devices
_GIB = 1 << 30


def _pci_dev(address: str, device_id: int = 0xE211) -> PCIDevice:
    return PCIDevice(
        address=address,
        class_="0x030000",
        vendor="0x8086",
        path=f"/sys/devices/pci0000:00/{address}",
        root="0000:00:00.0",
        # PCI configuration space: vendor ID, then device ID (little-endian).
        config=bytes([0x86, 0x80]) + device_id.to_bytes(2, "little") + bytes(60),
        switches=[],
    )


def _set_pci_devices(monkeypatch, *devs: PCIDevice):
    monkeypatch.setattr(
        intel.IntelDetector,
        "detect_pci_devices",
        staticmethod(lambda: {d.address: d for d in devs}),
    )


class _Struct:
    """
    A Sysman struct: the fake fills attributes in, the detector reads them out.
    """


class _Ref:
    def __init__(self, target):
        self.target = target


class _Double:
    def __init__(self, value=0.0):
        self.value = value


class _UInt:
    def __init__(self, value=0):
        self.value = value


class _Handle(ctypes.c_void_p):
    pass


@dataclass
class _FakeCard:
    """
    A fake card. `address` is what Sysman reports.
    """

    address: tuple = (0, 0x2B, 0, 0)
    device_id: int = 0xE211
    vendor_id: int = 0x8086
    device_type: int = 1
    flags: int = 0
    name: bytes = b"Intel(R) Arc(TM) Pro B60 Graphics"
    total: int = 24 * _GIB
    free: int = 24 * _GIB
    health: int = 1
    temperature: float | None = 35.0
    # Successive (active time, energy) readings, each with its timestamp.
    activity: list = field(default_factory=list)
    energy: list = field(default_factory=list)
    fail_memory: bool = False
    fail_pci: bool = False


class _FakeSysman:
    """
    A fake `pyzes`: it answers the Sysman calls of the detector for the given
    cards, in the given order, and counts the calls.
    """

    ZE_RESULT_SUCCESS = 0
    ZE_DEVICE_TYPE_GPU = 1
    ZES_STRUCTURE_TYPE_DEVICE_PROPERTIES = 1
    ZES_STRUCTURE_TYPE_PCI_PROPERTIES = 2
    ZES_STRUCTURE_TYPE_MEM_STATE = 3
    ZES_STRUCTURE_TYPE_TEMP_PROPERTIES = 4
    ZES_STRUCTURE_TYPE_ENGINE_PROPERTIES = 5
    ZES_STRUCTURE_TYPE_POWER_PROPERTIES = 6
    ZES_MEM_HEALTH_UNKNOWN = 0
    ZES_MEM_HEALTH_OK = 1
    ZES_MEM_HEALTH_DEGRADED = 2
    ZES_MEM_HEALTH_CRITICAL = 3
    ZES_MEM_HEALTH_REPLACE = 4
    ZES_TEMP_SENSORS_GPU = 1
    ZES_ENGINE_GROUP_ALL = 0
    c_uint32 = _UInt
    c_double = _Double
    zes_driver_handle_t = _Handle
    zes_device_handle_t = _Handle
    zes_mem_handle_t = _Handle
    zes_temp_handle_t = _Handle
    zes_engine_handle_t = _Handle
    zes_pwr_handle_t = _Handle
    zes_device_properties_t = _Struct
    zes_pci_properties_t = _Struct
    zes_mem_state_t = _Struct
    zes_temp_properties_t = _Struct
    zes_engine_properties_t = _Struct
    zes_engine_stats_t = _Struct
    zes_power_properties_t = _Struct
    zes_power_energy_counter_t = _Struct

    def __init__(self, *cards: _FakeCard):
        self.cards = list(cards)
        self.calls: dict[str, int] = {}
        self.init_error: Exception | None = None
        # "count" fails the call that asks for the number of drivers, "list" the
        # call that fills them in, once the number is known.
        self.fail_driver_get: str | None = None

    @staticmethod
    def byref(obj):
        return _Ref(obj)

    def _count(self, name: str):
        self.calls[name] = self.calls.get(name, 0) + 1

    def _card(self, handle) -> _FakeCard:
        return self.cards[(handle.value // 100) - 1]

    @staticmethod
    def _fill(count_ref, arr, values: list[int]):
        count_ref.target.value = len(values)
        if arr is not None:
            for i, v in enumerate(values):
                arr[i] = v

    def zesInit(self, flags=0):
        if self.init_error is not None:
            raise self.init_error
        return 0

    def zesDriverGet(self, count_ref, arr):
        if self.fail_driver_get == "count" or (
            self.fail_driver_get == "list" and arr is not None
        ):
            return 1
        self._fill(count_ref, arr, [100])
        return 0

    def zesDeviceGet(self, _driver, count_ref, arr):
        self._count("zesDeviceGet")
        self._fill(count_ref, arr, [(i + 1) * 100 for i in range(len(self.cards))])
        return 0

    def zesDeviceGetProperties(self, dev, ref):
        card = self._card(dev)
        uuid = bytes(16)
        ref.target.core = SimpleNamespace(
            vendorId=card.vendor_id,
            type=card.device_type,
            flags=card.flags,
            deviceId=card.device_id,
            uuid=SimpleNamespace(id=uuid),
            name=b"core-name",
        )
        ref.target.modelName = card.name
        ref.target.vendorName = b"Intel(R) Corporation"
        ref.target.driverVersion = b"1.2"
        return 0

    def zesDevicePciGetProperties(self, dev, ref):
        if self._card(dev).fail_pci:
            return 1
        domain, bus, device, function = self._card(dev).address
        ref.target.address = SimpleNamespace(
            domain=domain,
            bus=bus,
            device=device,
            function=function,
        )
        return 0

    def zesDeviceEnumMemoryModules(self, dev, count_ref, arr):
        self._fill(count_ref, arr, [dev.value + 1])
        return 0

    def zesMemoryGetState(self, mem, ref):
        card = self._card(_Handle(mem.value - 1))
        self._count("zesMemoryGetState")
        if card.fail_memory:
            return 1
        ref.target.size = card.total
        ref.target.free = card.free
        ref.target.health = card.health
        return 0

    def zesDeviceEnumTemperatureSensors(self, dev, count_ref, arr):
        self._count("zesDeviceEnumTemperatureSensors")
        has = self._card(dev).temperature is not None
        self._fill(count_ref, arr, [dev.value + 2] if has else [])
        return 0

    def zesTemperatureGetState(self, sensor, ref):
        ref.target.value = self._card(_Handle(sensor.value - 2)).temperature
        return 0

    def zesTemperatureGetProperties(self, _sensor, ref):
        ref.target.type = self.ZES_TEMP_SENSORS_GPU
        return 0

    def zesDeviceEnumEngineGroups(self, dev, count_ref, arr):
        self._count("zesDeviceEnumEngineGroups")
        has = bool(self._card(dev).activity)
        self._fill(count_ref, arr, [dev.value + 3] if has else [])
        return 0

    def zesEngineGetProperties(self, _eng, ref):
        ref.target.type = self.ZES_ENGINE_GROUP_ALL
        ref.target.onSubdevice = False
        return 0

    def zesEngineGetActivity(self, eng, ref):
        card = self._card(_Handle(eng.value - 3))
        ref.target.activeTime, ref.target.timestamp = card.activity.pop(0)
        return 0

    def zesDeviceEnumPowerDomains(self, dev, count_ref, arr):
        self._count("zesDeviceEnumPowerDomains")
        has = bool(self._card(dev).energy)
        self._fill(count_ref, arr, [dev.value + 4] if has else [])
        return 0

    def zesPowerGetProperties(self, _pwr, ref):
        ref.target.onSubdevice = False
        return 0

    def zesPowerGetEnergyCounter(self, pwr, ref):
        card = self._card(_Handle(pwr.value - 4))
        ref.target.energy, ref.target.timestamp = card.energy.pop(0)
        return 0


def _install(monkeypatch, *cards: _FakeCard) -> _FakeSysman:
    fake = _FakeSysman(*cards)
    monkeypatch.setattr(intel, "pyzes", fake)
    return fake


@pytest.fixture(autouse=True)
def _isolated_detector(monkeypatch):
    """
    Pin the host as seen by the detector: these tests must not depend on the
    Intel GPUs, or the lack of them, of the machine they run on.
    """
    monkeypatch.setattr(intel.envs, "GPUSTACK_RUNTIME_DETECT", "Auto", raising=False)
    monkeypatch.setattr(
        intel.envs,
        "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK",
        False,
        raising=False,
    )
    monkeypatch.setattr(
        intel.envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        True,
        raising=False,
    )
    monkeypatch.setattr(intel, "_FIRST_SAMPLE_WAIT", 0)
    monkeypatch.setattr(intel, "_STATE", intel._SysmanState())
    # The detector tests do not depend on the privileges of the test runner.
    monkeypatch.setattr(intel, "_effective_capabilities", lambda: 1 << 38)
    monkeypatch.setattr(intel, "_get_drm_ids", lambda _bdf: (None, None))
    monkeypatch.setattr(intel, "get_numa_node_by_bdf", lambda _bdf: "")
    _set_pci_devices(
        monkeypatch,
        _pci_dev("0000:2b:00.0"),
        _pci_dev("0000:2f:00.0"),
    )
    intel._can_read_usage.cache_clear()
    intel.IntelDetector.is_supported.cache_clear()
    yield
    intel._can_read_usage.cache_clear()
    intel.IntelDetector.is_supported.cache_clear()


def test_bdf_to_cdi_uid():
    assert intel._bdf_to_cdi_uid("0000:2b:00.0", "0xe211") == "0000-2b-00-0-0xe211"


# Identity


def test_identity_uses_the_address_sysman_reports(monkeypatch):
    _install(monkeypatch, _FakeCard(address=(0, 0x2B, 0, 0)))
    (card,) = intel._enumerate()
    assert card.bdf == "0000:2b:00.0"
    assert card.uid == "0000-2b-00-0-0xe211"
    assert card.name == "Intel(R) Arc(TM) Pro B60 Graphics"
    assert card.driver_version == "1.2"


def test_identity_skips_a_card_whose_address_cannot_be_read(monkeypatch):
    # Without its address a card has no identity: the uuid and the order derive from it.
    _install(
        monkeypatch,
        _FakeCard(fail_pci=True),
        _FakeCard(address=(0, 0x2F, 0, 0)),
    )
    assert [c.bdf for c in intel._enumerate()] == ["0000:2f:00.0"]


def test_the_index_is_the_level_zero_ordinal_when_an_integrated_gpu_takes_a_place(
    monkeypatch,
):
    # The integrated GPU is not reported, but it is the first device of Level Zero
    # in PCI order, so `ZE_AFFINITY_MASK=0` would select it, not the first card.
    _install(
        monkeypatch,
        _FakeCard(address=(0, 0x04, 0, 0)),
        _FakeCard(address=(0, 0x00, 2, 0), flags=0x1, device_id=0x7D55),
        _FakeCard(address=(0, 0x03, 0, 0)),
    )
    devs = intel.IntelDetector().detect_info()
    assert [(d.index, d.appendix["pci_bdf"]) for d in devs] == [
        (1, "0000:03:00.0"),
        (2, "0000:04:00.0"),
    ]


@pytest.mark.parametrize(
    "card",
    [
        _FakeCard(vendor_id=0x10DE),
        _FakeCard(flags=0x2),  # a sub-device (tile)
        _FakeCard(flags=0x1),  # an integrated GPU
    ],
    ids=["foreign vendor", "sub-device", "integrated"],
)
def test_identity_skips_what_is_not_a_gpu_to_report(monkeypatch, card):
    _install(monkeypatch, card)
    assert intel._enumerate() == []


# Inventory


def test_detect_info_sorts_by_address_whatever_the_sysman_order(monkeypatch):
    # Level Zero does not enumerate in PCI order: 03:00, 06:00, 06:01, 03:01.
    locations = [(3, 0, 0), (6, 0, 0), (6, 1, 0), (3, 1, 0)]
    _set_pci_devices(
        monkeypatch,
        *(_pci_dev(f"0000:{b:02x}:{d:02x}.{f}") for b, d, f in locations),
    )
    _install(
        monkeypatch,
        *(_FakeCard(address=(0, b, d, f)) for b, d, f in locations),
    )
    devs = intel.IntelDetector().detect_info()
    assert [(d.index, d.appendix["pci_bdf"]) for d in devs] == [
        (0, "0000:03:00.0"),
        (1, "0000:03:01.0"),
        (2, "0000:06:00.0"),
        (3, "0000:06:01.0"),
    ]
    assert all(d.manufacturer == ManufacturerEnum.INTEL for d in devs)
    assert devs[0].uuid == "0000-03-00-0-0xe211"
    assert devs[0].memory == 24 * 1024


def test_detect_info_reports_the_drm_nodes_and_numa(monkeypatch):
    monkeypatch.setattr(intel, "_get_drm_ids", lambda _bdf: (4, 132))
    monkeypatch.setattr(intel, "get_numa_node_by_bdf", lambda _bdf: "1")
    _install(monkeypatch, _FakeCard())
    (dev,) = intel.IntelDetector().detect_info()
    assert dev.appendix["card_id"] == 4
    assert dev.appendix["renderd_id"] == 132
    assert dev.appendix["numa"] == "1"


def test_a_container_reports_only_the_cards_it_was_given(monkeypatch):
    # Sysfs lists every card of the host, Level Zero only the injected one.
    _install(monkeypatch, _FakeCard(address=(0, 0x2F, 0, 0)))
    devs = intel.IntelDetector().detect_info()
    assert [d.appendix["pci_bdf"] for d in devs] == ["0000:2f:00.0"]
    assert len(intel.IntelDetector.detect_pci_devices()) == 2


def test_detect_info_makes_no_usage_call(monkeypatch):
    fake = _install(monkeypatch, _FakeCard(activity=[(1, 1)], energy=[(1, 1)]))
    intel.IntelDetector().detect_info()
    for name in (
        "zesDeviceEnumTemperatureSensors",
        "zesDeviceEnumEngineGroups",
        "zesDeviceEnumPowerDomains",
    ):
        assert name not in fake.calls


def test_nothing_is_reported_without_level_zero(monkeypatch):
    fake = _install(monkeypatch, _FakeCard())
    fake.init_error = OSError("libze_loader.so.1: cannot open shared object file")
    assert not intel.IntelDetector.is_supported()
    assert intel.IntelDetector().detect_info() is None


def test_is_supported_does_not_depend_on_the_cards_visible_when_first_asked(
    monkeypatch,
):
    # The answer is cached for the life of the process, so a card that is not
    # visible yet (driver still binding, device not injected yet) must not
    # disable the detector for good: only the library is checked.
    fake = _install(monkeypatch)
    assert intel.IntelDetector.is_supported()
    # Enumerating the cards is left to detect_info.
    assert "zesDeviceGet" not in fake.calls

    det = intel.IntelDetector()
    assert det.detect_info() == []

    fake.cards.append(_FakeCard())
    (dev,) = det.detect_info()
    assert dev.uuid == "0000-2b-00-0-0xe211"


def test_is_supported_needs_an_intel_pci_device(monkeypatch):
    _install(monkeypatch, _FakeCard())
    _set_pci_devices(monkeypatch)
    assert not intel.IntelDetector.is_supported()

    # The check can be switched off, e.g. for WSL, which has no PCI bus.
    monkeypatch.setattr(
        intel.envs,
        "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK",
        True,
        raising=False,
    )
    intel.IntelDetector.is_supported.cache_clear()
    assert intel.IntelDetector.is_supported()


def test_is_supported_honours_the_detector_selection(monkeypatch):
    _install(monkeypatch, _FakeCard())
    monkeypatch.setattr(intel.envs, "GPUSTACK_RUNTIME_DETECT", "NVIDIA", raising=False)
    assert not intel.IntelDetector.is_supported()


def test_detect_pci_devices_only_lists_intel_gpus(monkeypatch):
    calls = []

    def fake_get_pci_devices(**kwargs):
        calls.append(kwargs)
        return [_pci_dev("0000:2b:00.0")]

    monkeypatch.setattr(intel, "get_pci_devices", fake_get_pci_devices)
    _DETECT_PCI_DEVICES.cache_clear()
    try:
        assert list(_DETECT_PCI_DEVICES()) == ["0000:2b:00.0"]
    finally:
        _DETECT_PCI_DEVICES.cache_clear()
    # Intel's vendor ID alone also matches its NICs and bridges: restrict to
    # display controllers.
    assert calls == [{"vendor": "0x8086", "class_prefix": "0x03"}]


# Usage


def test_detect_usage_reuses_the_identity_and_reads_the_usage(monkeypatch):
    fake = _install(
        monkeypatch,
        _FakeCard(
            free=20 * _GIB,
            temperature=41.0,
            activity=[(1_000, 100_000), (51_000, 200_000)],
            energy=[(1_000_000, 100_000), (7_000_000, 200_000)],
        ),
    )
    det = intel.IntelDetector()
    devs = det.detect_info()
    enumerations = fake.calls["zesDeviceGet"]

    det.detect_usage(devs)

    assert fake.calls["zesDeviceGet"] == enumerations
    (dev,) = devs
    assert dev.memory_used == 4 * 1024
    assert dev.memory_utilization == pytest.approx(100 * 4 / 24, abs=0.01)
    assert dev.temperature == pytest.approx(41.0)
    assert dev.cores_utilization == pytest.approx(50.0)
    assert dev.power_used == pytest.approx(60.0)  # 6 J over 100 ms


def test_an_idle_card_is_zero_and_an_unmeasurable_card_is_none(monkeypatch):
    # No engine group, as in a VM: the utilization cannot be measured, which is
    # not the same as an idle card.
    _install(monkeypatch, _FakeCard(free=20 * _GIB))
    det = intel.IntelDetector()
    devs = det.detect_info()
    det.detect_usage(devs)
    assert devs[0].cores_utilization is None
    assert devs[0].memory_used == 4 * 1024

    intel._STATE.samples.clear()
    intel._STATE.rates.clear()
    _install(
        monkeypatch,
        _FakeCard(
            free=20 * _GIB,
            activity=[(1_000, 100_000), (1_000, 200_000)],
        ),
    )
    det = intel.IntelDetector()
    devs = det.detect_info()
    det.detect_usage(devs)
    assert devs[0].cores_utilization == 0


@pytest.mark.parametrize("failing_call", ["count", "list"])
def test_no_device_is_listed_when_the_driver_list_cannot_be_read(
    monkeypatch,
    failing_call,
):
    fake = _install(monkeypatch, _FakeCard())
    fake.fail_driver_get = failing_call
    assert intel._zes_devices() == []
    assert intel.IntelDetector().detect_info() == []


def test_a_device_without_an_appendix_does_not_break_the_detector(monkeypatch):
    # `Device.appendix` is None unless the detector that built the device sets it.
    _install(monkeypatch, _FakeCard())
    det = intel.IntelDetector()
    bare = Device(manufacturer=ManufacturerEnum.INTEL, uuid="no-appendix")
    assert bare.appendix is None

    assert det.detect_usage([bare]) == [bare]
    assert det.get_topology([bare]).devices_numa_affinities[0] == ""
    assert cdi_intel.IntelGenerator().generate([bare]) is None


def test_the_first_sample_wait_does_not_hold_the_lock(monkeypatch):
    waits = []

    def sleep(_seconds):
        waits.append(intel._STATE.lock.locked())

    monkeypatch.setattr(intel.time, "sleep", sleep)
    _install(
        monkeypatch,
        _FakeCard(
            activity=[(1_000, 100_000), (51_000, 200_000)],
            energy=[(1_000_000, 100_000), (7_000_000, 200_000)],
        ),
    )
    det = intel.IntelDetector()
    det.detect_usage(det.detect_info())
    assert waits == [False]


def test_detect_usage_looks_the_devices_up_again_if_unknown(monkeypatch):
    fake = _install(monkeypatch, _FakeCard(free=20 * _GIB))
    devs = intel.IntelDetector().detect_info()
    intel._STATE.handles.clear()
    enumerations = fake.calls["zesDeviceGet"]

    intel.IntelDetector().detect_usage(devs)

    assert fake.calls["zesDeviceGet"] > enumerations
    assert devs[0].memory_used == 4 * 1024


def test_detect_usage_isolates_a_card_that_cannot_be_read(monkeypatch):
    _install(
        monkeypatch,
        _FakeCard(free=20 * _GIB),
        _FakeCard(
            address=(0, 0x2F, 0, 0),
            free=10 * _GIB,
            temperature=None,
        ),
    )
    det = intel.IntelDetector()
    devs = det.detect_info()
    monkeypatch.setattr(
        intel,
        "_zes_temperature",
        lambda handle: (_ for _ in ()).throw(RuntimeError("wedged"))
        if handle is intel._STATE.handles["0000:2f:00.0"]
        else 30.0,
    )
    det.detect_usage(devs)
    assert devs[0].memory_used == 4 * 1024
    assert devs[0].temperature == pytest.approx(30.0)
    # The card that failed keeps what the information query read.
    assert devs[1].memory_used == 0


def test_the_rates_of_back_to_back_polls_are_not_recomputed(monkeypatch):
    # Engine timestamps use 19.2 MHz PMU ticks (192_000 per 10 ms), as on Linux Xe.
    times = iter([10.0, 10.1, 10.11, 10.31])
    monkeypatch.setattr(intel.time, "monotonic", lambda: next(times))
    card = _FakeCard(
        activity=[
            (1_000, 1_920_000),  # t=10.00s: first sample
            (961_000, 3_840_000),  # t=10.10s: 50% over 100 ms
            (1_153_000, 4_032_000),  # t=10.11s: 10 ms later (192k ticks > 50k), kept
            (1_921_000, 7_680_000),  # t=10.31s: 210 ms after second: 25%
        ],
        energy=[
            (1_000_000, 100_000),
            (7_000_000, 200_000),
            (8_000_000, 210_000),
            (15_000_000, 400_000),
        ],
    )
    _install(monkeypatch, card)
    det = intel.IntelDetector()
    devs = det.detect_info()

    det.detect_usage(devs)
    assert devs[0].cores_utilization == pytest.approx(50.0)
    assert devs[0].power_used == pytest.approx(60.0)

    det.detect_usage(devs)
    assert devs[0].cores_utilization == pytest.approx(50.0)
    assert devs[0].power_used == pytest.approx(60.0)

    det.detect_usage(devs)
    assert devs[0].cores_utilization == pytest.approx(25.0)
    assert devs[0].power_used == pytest.approx(40.0)


def test_zero_timestamp_delta_preserves_previous_rates(monkeypatch):
    times = iter([10.0, 10.1, 11.1, 12.1, 13.1])
    monkeypatch.setattr(intel.time, "monotonic", lambda: next(times))
    card = _FakeCard(
        activity=[
            (1_000, 100_000),
            (51_000, 200_000),  # 50%
            (51_000, 200_000),  # d_ts == 0: previous util is preserved
            (10_000, 150_000),  # reset/wrap: returns None, not stale 50%
            # 5th poll has empty activity list -> counter unreadable -> None
        ],
        energy=[
            (1_000_000, 100_000),
            (7_000_000, 200_000),  # 60 W
            (7_000_000, 200_000),  # d_t == 0: previous power is preserved
            (1_000_000, 150_000),  # reset/wrap: returns None, not stale 60 W
            # 5th poll has empty energy list -> counter unreadable -> None
        ],
    )
    _install(monkeypatch, card)
    det = intel.IntelDetector()
    devs = det.detect_info()

    det.detect_usage(devs)
    assert devs[0].cores_utilization == pytest.approx(50.0)
    assert devs[0].power_used == pytest.approx(60.0)

    det.detect_usage(devs)
    assert devs[0].cores_utilization == pytest.approx(50.0)
    assert devs[0].power_used == pytest.approx(60.0)

    # Reset/wrap clears stale rates to None.
    det.detect_usage(devs)
    assert devs[0].cores_utilization is None
    assert devs[0].power_used is None

    # Unreadable counters also yield None rather than retaining stale rates.
    det.detect_usage(devs)
    assert devs[0].cores_utilization is None
    assert devs[0].power_used is None


def test_npu_device_is_skipped_and_does_not_shift_gpu_ordinals(monkeypatch):
    _install(
        monkeypatch,
        _FakeCard(address=(0, 0x0B, 0, 0), device_type=4),  # ZE_DEVICE_TYPE_VPU (NPU)
        _FakeCard(address=(0, 0x2B, 0, 0), device_type=1),  # GPU
    )
    devs = intel.IntelDetector().detect_info()
    assert len(devs) == 1
    assert devs[0].index == 0
    assert devs[0].appendix["pci_bdf"] == "0000:2b:00.0"


def test_device_without_pci_bdf_does_not_re_enumerate_on_usage(monkeypatch):
    fake = _install(monkeypatch, _FakeCard(free=20 * _GIB))
    det = intel.IntelDetector()
    devs = det.detect_info()
    enumerations = fake.calls["zesDeviceGet"]

    orphan = Device(
        manufacturer=ManufacturerEnum.INTEL,
        index=9,
        name="Orphan",
        uuid="orphan-uid",
        appendix={},
    )
    det.detect_usage([*devs, orphan])
    assert fake.calls["zesDeviceGet"] == enumerations


def test_detect_backend_does_not_shadow_nvidia_on_mixed_igpu_host(monkeypatch):
    _install(
        monkeypatch,
        _FakeCard(address=(0, 0x00, 2, 0), flags=intel._ZE_DEVICE_FLAG_INTEGRATED),
    )

    class _FakeNVIDIA:
        name = "nvidia"
        manufacturer = ManufacturerEnum.NVIDIA
        backend = "cuda"

        @staticmethod
        def is_supported():
            return True

        @staticmethod
        def detect(usage=True):  # noqa: ARG004
            return [Device(manufacturer=ManufacturerEnum.NVIDIA, index=0, uuid="GPU-0")]

    monkeypatch.setattr(
        detector_mod,
        "_DETECTORS",
        [intel.IntelDetector(), _FakeNVIDIA()],
    )
    assert detector_mod.detect_backend(fast=True) == "cuda"
    assert detector_mod.detect_backend(fast=False) == ["cuda"]


def test_pyzes_load_exception_is_cloned(monkeypatch):
    err = OSError("libze_loader.so.1: cannot open shared object file")
    monkeypatch.setattr(pyzes_mod, "_libLoadException", err)
    caught = []
    for _ in range(2):
        with pytest.raises(OSError, match="libze_loader") as exc_info:
            pyzes_mod.zesInit()
        caught.append(exc_info.value)
    assert caught[0] is not err
    assert caught[1] is not err
    assert caught[0] is not caught[1]


def test_pyzes_contract(monkeypatch):
    if importlib.util.find_spec("pyzes") is None:
        pytest.skip("pyzes is not installed")

    # pyzes dlopens libze_loader.so at import time; stub ctypes.CDLL when the
    # shared library is absent so the contract test still runs on CI hosts.
    if "pyzes" in sys.modules:
        real_pyzes = sys.modules["pyzes"]
    else:
        monkeypatch.setattr(ctypes, "CDLL", lambda *_a, **_kw: SimpleNamespace())
        monkeypatch.delitem(sys.modules, "pyzes", raising=False)
        real_pyzes = importlib.import_module("pyzes")
        monkeypatch.setitem(sys.modules, "pyzes", real_pyzes)
        monkeypatch.delitem(sys.modules, "pyzes", raising=False)

    for name in (
        "ZE_RESULT_SUCCESS",
        "ZE_DEVICE_TYPE_GPU",
        "ZES_STRUCTURE_TYPE_DEVICE_PROPERTIES",
        "ZES_STRUCTURE_TYPE_PCI_PROPERTIES",
        "ZES_STRUCTURE_TYPE_MEM_STATE",
        "ZES_STRUCTURE_TYPE_TEMP_PROPERTIES",
        "ZES_STRUCTURE_TYPE_ENGINE_PROPERTIES",
        "ZES_STRUCTURE_TYPE_POWER_PROPERTIES",
        "ZES_MEM_HEALTH_UNKNOWN",
        "ZES_MEM_HEALTH_OK",
        "ZES_MEM_HEALTH_DEGRADED",
        "ZES_MEM_HEALTH_CRITICAL",
        "ZES_MEM_HEALTH_REPLACE",
        "ZES_TEMP_SENSORS_GPU",
        "ZES_ENGINE_GROUP_ALL",
        "c_uint32",
        "c_double",
        "byref",
        "zesInit",
        "zesDriverGet",
        "zesDeviceGet",
        "zesDeviceGetProperties",
        "zesDevicePciGetProperties",
        "zesDeviceEnumMemoryModules",
        "zesMemoryGetState",
        "zesDeviceEnumTemperatureSensors",
        "zesTemperatureGetState",
        "zesTemperatureGetProperties",
        "zesDeviceEnumEngineGroups",
        "zesEngineGetProperties",
        "zesEngineGetActivity",
        "zesDeviceEnumPowerDomains",
        "zesPowerGetProperties",
        "zesPowerGetEnergyCounter",
    ):
        assert hasattr(real_pyzes, name), f"missing pyzes.{name}"

    dev_props = real_pyzes.zes_device_properties_t()
    for field_name in ("vendorId", "type", "flags", "deviceId", "name"):
        assert hasattr(dev_props.core, field_name)
    for field_name in ("modelName", "vendorName", "driverVersion"):
        assert hasattr(dev_props, field_name)

    pci_props = real_pyzes.zes_pci_properties_t()
    for field_name in ("domain", "bus", "device", "function"):
        assert hasattr(pci_props.address, field_name)

    mem_state = real_pyzes.zes_mem_state_t()
    for field_name in ("size", "free", "health"):
        assert hasattr(mem_state, field_name)

    eng_props = real_pyzes.zes_engine_properties_t()
    for field_name in ("type", "onSubdevice"):
        assert hasattr(eng_props, field_name)

    eng_stats = real_pyzes.zes_engine_stats_t()
    for field_name in ("activeTime", "timestamp"):
        assert hasattr(eng_stats, field_name)

    pwr_props = real_pyzes.zes_power_properties_t()
    assert hasattr(pwr_props, "onSubdevice")

    energy = real_pyzes.zes_power_energy_counter_t()
    for field_name in ("energy", "timestamp"):
        assert hasattr(energy, field_name)


def test_counters_rates():
    prev = {"active": (1_000, 10_000), "energy": (5_000_000, 1_000_000)}
    cur = {"active": (1_500, 11_000), "energy": (65_000_000, 2_000_000)}
    rates = intel._counters_rates(prev, cur)
    assert rates["util"] == pytest.approx(0.5)
    assert rates["power"] == pytest.approx(60.0)  # 60 J over 1 s
    # A wrapped counter or a missing sample gives no rate rather than a wrong one.
    assert intel._counters_rates({}, cur) == {}
    assert "util" not in intel._counters_rates(cur, prev)


# Health


@pytest.mark.parametrize(
    "health, expected",
    [
        (None, DeviceMemoryStatusEnum.HEALTHY),  # unreadable
        (0, DeviceMemoryStatusEnum.HEALTHY),  # unknown
        (1, DeviceMemoryStatusEnum.HEALTHY),  # ok
        (2, DeviceMemoryStatusEnum.HEALTHY),  # degraded, still works
        (3, DeviceMemoryStatusEnum.UNHEALTHY),  # critical
        (4, DeviceMemoryStatusEnum.UNHEALTHY),  # replace
    ],
)
def test_memory_status_follows_a_readable_verdict(monkeypatch, health, expected):
    _install(monkeypatch)
    monkeypatch.setattr(
        intel.envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    assert intel._memory_status(health) == expected


def test_memory_status_is_healthy_when_the_health_check_is_off(monkeypatch):
    _install(monkeypatch)
    assert intel._memory_status(4) == DeviceMemoryStatusEnum.HEALTHY


def test_both_queries_carry_the_memory_status(monkeypatch):
    monkeypatch.setattr(
        intel.envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    _install(monkeypatch, _FakeCard(health=3))
    det = intel.IntelDetector()
    devs = det.detect_info()
    assert devs[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY
    devs[0].memory_status = DeviceMemoryStatusEnum.HEALTHY
    det.detect_usage(devs)
    assert devs[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY


def test_a_memory_that_cannot_be_read_is_healthy(monkeypatch):
    monkeypatch.setattr(
        intel.envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )
    _install(monkeypatch, _FakeCard(fail_memory=True))
    (dev,) = intel.IntelDetector().detect_info()
    assert dev.memory_status == DeviceMemoryStatusEnum.HEALTHY
    assert dev.memory == 0


# Permission to read the usage


@pytest.mark.parametrize(
    "caps, expected, warns",
    [
        (1 << 38, True, False),  # CAP_PERFMON
        (1 << 21, True, False),  # CAP_SYS_ADMIN
        (0, False, True),
        (1 << 12, False, True),  # an unrelated capability
        (None, True, False),  # unreadable: do not warn
    ],
)
def test_usage_needs_perfmon(monkeypatch, caplog, caps, expected, warns):
    monkeypatch.setattr(intel, "_effective_capabilities", lambda: caps)
    intel._can_read_usage.cache_clear()
    with caplog.at_level("WARNING"):
        assert intel._can_read_usage() is expected
        intel._can_read_usage()  # cached: warns only once
    assert caplog.text.count("CAP_PERFMON") == (1 if warns else 0)


def test_effective_capabilities_reads_proc_status(monkeypatch, tmp_path):
    status = tmp_path / "status"
    status.write_text("Name:\tx\nCapEff:\t0000004000000000\nCapAmb:\t0\n")
    real_path = intel.Path
    monkeypatch.setattr(
        intel,
        "Path",
        lambda p: status if p == "/proc/self/status" else real_path(p),
    )
    assert intel._effective_capabilities() == 1 << 38


# CDI


def _intel_devices():
    return [
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=i,
            name="Arc",
            uuid=f"0000-{bus}-00-0-0xe211",
            appendix={"pci_bdf": f"0000:{bus}:00.0", "card_id": c, "renderd_id": r},
        )
        for i, (bus, c, r) in enumerate([("2b", 0, 128), ("2f", 1, 129)])
    ]


def _fake_cdi(monkeypatch, *, card: bool = True):
    monkeypatch.setattr(
        cdi_intel,
        "manufacturer_to_cdi_kind",
        lambda _: "intel.com/gpu",
    )
    monkeypatch.setattr(
        cdi_intel,
        "device_to_cdi_device_node",
        lambda path, **_: (
            None
            if ("/dev/dri/card" in path and not card)
            else ConfigDeviceNode(path=path, type_="c")
        ),
    )


def test_cdi_generator_names_devices_by_uuid_only(monkeypatch):
    _fake_cdi(monkeypatch)
    config = cdi_intel.IntelGenerator().generate(_intel_devices())
    assert config.kind == "intel.com/gpu"
    # What Intel's own generator emits: one entry per card, named by uuid.
    by_name = {d.name: d for d in config.devices}
    assert set(by_name) == {"0000-2b-00-0-0xe211", "0000-2f-00-0-0xe211"}
    paths = [
        n.path for n in by_name["0000-2f-00-0-0xe211"].container_edits.device_nodes
    ]
    assert paths == ["/dev/dri/card1", "/dev/dri/renderD129"]
    # No vendor runtime env is injected: Intel has no container runtime.
    assert not config.container_edits or not config.container_edits.env


def test_cdi_generator_skips_devices_without_nodes(monkeypatch, caplog):
    monkeypatch.setattr(
        cdi_intel,
        "manufacturer_to_cdi_kind",
        lambda _: "intel.com/gpu",
    )
    monkeypatch.setattr(cdi_intel, "device_to_cdi_device_node", lambda *_a, **_k: None)
    with caplog.at_level("WARNING"):
        assert cdi_intel.IntelGenerator().generate(_intel_devices()) is None
    assert "No Intel CDI devices generated" in caplog.text


def test_cdi_generator_keeps_renderd_when_card_missing(monkeypatch):
    _fake_cdi(monkeypatch, card=False)
    config = cdi_intel.IntelGenerator().generate(_intel_devices())
    by_name = {d.name: d for d in config.devices}
    assert [
        n.path for n in by_name["0000-2b-00-0-0xe211"].container_edits.device_nodes
    ] == ["/dev/dri/renderD128"]
