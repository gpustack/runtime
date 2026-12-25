# The fake names methods after the vendor's NVML-style symbols.
# ruff: noqa: N802, SLF001

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from gpustack_runtime import envs
from gpustack_runtime.cmds.detector import format_devices_table
from gpustack_runtime.detector import (
    available_backends,
    available_manufacturers,
    backend_to_manufacturer,
    denglin,
    detect_devices,
)
from gpustack_runtime.detector.__types__ import (
    _IDENTITY_CACHE,
    DeviceMemoryStatusEnum,
    ManufacturerEnum,
)
from gpustack_runtime.detector.denglin import DenglinDetector

_FIRST_UUID = "GPU-00000000-0000-0000-0000-000000000008"
_SECOND_UUID = "GPU-00000000-0000-0000-0000-000000000009"
_THIRD_UUID = "GPU-00000000-0000-0000-0000-000000000012"
_MIB = 1024 * 1024
_EXPECTED_POWER_USED = 19.84
_EXPECTED_REFRESHED_MEMORY_UTILIZATION = 91.55
_IS_SUPPORTED = DenglinDetector.is_supported
_DETECT_PCI_DEVICES = DenglinDetector.detect_pci_devices


def _record(
    index: int,
    uuid: str,
    *,
    name: str = "KS38 QUAD-0",
    bdf: str | None = None,
    memory: int = 32768,
    memory_used: int = 292,
    utilization: int = 0,
    temperature: int = 43,
    power: int = 26,
    power_used: float = 5.3,
    board_id: int | None = None,
):
    return SimpleNamespace(
        index=index,
        uuid=uuid,
        name=name,
        bdf=bdf or f"00000000:{index:02X}:00.0",
        board_id=index // 4 if board_id is None else board_id,
        memory=memory,
        memory_used=memory_used,
        utilization=utilization,
        temperature=temperature,
        power=power,
        power_used=power_used,
    )


def _records(count: int = 3):
    values = [
        _record(
            8,
            _FIRST_UUID,
            bdf="00000000:25:00.0",
            memory_used=31145,
            utilization=91,
            temperature=61,
            power_used=19.84,
        ),
        _record(
            9,
            _SECOND_UUID,
            name="KS38 QUAD-1",
            bdf="00000000:26:00.0",
            memory_used=31129,
            utilization=87,
            temperature=56,
            power_used=19.5,
        ),
        _record(12, _THIRD_UUID, bdf="00000000:2B:00.0"),
    ]
    return values[:count]


class _FakeDLML:
    def __init__(self, records=None):
        self.records = list(_records() if records is None else records)
        self.calls = []
        self.errors = {}
        self.minor_numbers = {
            enumeration: record.index for enumeration, record in enumerate(self.records)
        }

    def _call(self, name, handle=None):
        self.calls.append((name, handle))
        error = self.errors.get((name, handle), self.errors.get(name))
        if error:
            raise error

    def _record(self, handle):
        return self.records[handle]

    def nvmlInit(self):
        self._call("nvmlInit")

    def nvmlSystemGetDriverVersion(self):
        self._call("nvmlSystemGetDriverVersion")
        return "2.5.38"

    def nvmlDeviceGetCount(self):
        self._call("nvmlDeviceGetCount")
        return len(self.records)

    def nvmlDeviceGetHandleByIndex(self, index):
        self._call("nvmlDeviceGetHandleByIndex", index)
        return index

    def nvmlDeviceGetName(self, handle):
        self._call("nvmlDeviceGetName", handle)
        return self._record(handle).name

    def nvmlDeviceGetUUID(self, handle):
        self._call("nvmlDeviceGetUUID", handle)
        return self._record(handle).uuid

    def nvmlDeviceGetPciInfo(self, handle):
        self._call("nvmlDeviceGetPciInfo", handle)
        return SimpleNamespace(busId=self._record(handle).bdf.encode())

    def nvmlDeviceGetMinorNumber(self, handle):
        self._call("nvmlDeviceGetMinorNumber", handle)
        value = self.minor_numbers.get(handle)
        if value is None:
            raise denglin.pydlml.DLMLError(denglin.pydlml.NVML_ERROR_NOT_SUPPORTED)
        return value

    def nvmlDeviceGetBoardId(self, handle):
        self._call("nvmlDeviceGetBoardId", handle)
        return self._record(handle).board_id

    def nvmlDeviceGetMemoryInfo(self, handle):
        self._call("nvmlDeviceGetMemoryInfo", handle)
        record = self._record(handle)
        return SimpleNamespace(
            total=record.memory * _MIB,
            used=record.memory_used * _MIB,
        )

    def nvmlDeviceGetUtilizationRates(self, handle):
        self._call("nvmlDeviceGetUtilizationRates", handle)
        return SimpleNamespace(gpu=self._record(handle).utilization, memory=0)

    def nvmlDeviceGetTemperature(self, handle, sensor):
        self._call("nvmlDeviceGetTemperature", handle)
        assert sensor == denglin.pydlml.NVML_TEMPERATURE_GPU
        return self._record(handle).temperature

    def nvmlDeviceGetPowerManagementDefaultLimit(self, handle):
        self._call("nvmlDeviceGetPowerManagementDefaultLimit", handle)
        return self._record(handle).power * 1000

    def nvmlDeviceGetPowerUsage(self, handle):
        self._call("nvmlDeviceGetPowerUsage", handle)
        return round(self._record(handle).power_used * 1000)


@pytest.fixture
def fake_dlml(monkeypatch):
    fake = _FakeDLML()
    for name in (
        "nvmlInit",
        "nvmlSystemGetDriverVersion",
        "nvmlDeviceGetCount",
        "nvmlDeviceGetHandleByIndex",
        "nvmlDeviceGetName",
        "nvmlDeviceGetUUID",
        "nvmlDeviceGetPciInfo",
        "nvmlDeviceGetMinorNumber",
        "nvmlDeviceGetBoardId",
        "nvmlDeviceGetMemoryInfo",
        "nvmlDeviceGetUtilizationRates",
        "nvmlDeviceGetTemperature",
        "nvmlDeviceGetPowerManagementDefaultLimit",
        "nvmlDeviceGetPowerUsage",
    ):
        monkeypatch.setattr(denglin.pydlml, name, getattr(fake, name))
    return fake


@pytest.fixture(autouse=True)
def _dlml_environment(monkeypatch, fake_dlml):
    state = _IDENTITY_CACHE.state(ManufacturerEnum.DENGLIN)
    with state.condition:
        state.entry = None
        state.flight = None
    fake_dlml.calls.clear()
    for name in (
        "SLURM_JOB_ID",
        "SLURM_JOB_GPUS",
        "DENGLIN_DEVICES",
        "CUDA_VISIBLE_DEVICES",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS",
        False,
        raising=False,
    )
    monkeypatch.setattr(denglin, "get_numa_node_by_bdf", lambda _bdf: "0")
    monkeypatch.setattr(
        DenglinDetector,
        "is_supported",
        staticmethod(lambda: True),
    )
    yield
    with state.condition:
        state.entry = None
        state.flight = None


def _enable_metrics(monkeypatch):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS",
        True,
        raising=False,
    )


def test_detect_info_reports_inventory_without_usage():
    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 9, 12]
    first = devices[0]
    assert first.manufacturer is ManufacturerEnum.DENGLIN
    assert first.name == "KS38"
    assert first.uuid == _FIRST_UUID
    assert first.driver_version == "2.5.38"
    assert first.memory == 32768
    assert first.memory_used == 0
    assert first.cores_utilization == 0
    assert first.memory_utilization == 0
    assert first.temperature is None
    assert first.power is None
    assert first.power_used is None
    assert first.appendix == {
        "card_id": 8,
        "bdf": "0000:25:00.0",
        "raw_name": "KS38 QUAD-0",
        "chip_suffix": "-0",
        "board_id": 2,
        "numa": "0",
    }
    assert first.compute_capability is None


@pytest.mark.parametrize(
    "raw_name, expected_name, expected_suffix",
    [
        ("KS38 QUAD-2", "KS38", "-2"),
        ("KS38 DUAL-1", "KS38", "-1"),
        ("KS38-3", "KS38", "-3"),
        ("KS38", "KS38", None),
        ("CustomChip", "CustomChip", None),
    ],
)
def test_detect_info_normalizes_multichip_device_names(
    fake_dlml,
    raw_name,
    expected_name,
    expected_suffix,
):
    fake_dlml.records = [_record(8, _FIRST_UUID, name=raw_name)]

    devices = DenglinDetector().detect_info()

    assert devices[0].name == expected_name
    if expected_suffix is None:
        assert "raw_name" not in devices[0].appendix
        assert "chip_suffix" not in devices[0].appendix
    else:
        assert devices[0].appendix["raw_name"] == raw_name
        assert devices[0].appendix["chip_suffix"] == expected_suffix


def test_detect_info_omits_unavailable_board_id(fake_dlml):
    fake_dlml.errors["nvmlDeviceGetBoardId"] = denglin.pydlml.DLMLError(
        denglin.pydlml.NVML_ERROR_NOT_SUPPORTED,
    )

    devices = DenglinDetector().detect_info()

    assert len(devices) == 3
    assert all("board_id" not in dev.appendix for dev in devices)


def test_detect_info_reports_optional_power_limit(monkeypatch):
    _enable_metrics(monkeypatch)

    devices = DenglinDetector().detect_info()

    assert devices[0].power == 26
    assert devices[0].temperature is None
    assert devices[0].power_used is None


def test_detect_usage_merges_metrics_by_uuid(monkeypatch, fake_dlml):
    _enable_metrics(monkeypatch)
    det = DenglinDetector()
    devices = det.detect_info()
    devices.reverse()
    fake_dlml.records[0].memory_used = 30000
    fake_dlml.records[0].utilization = 0

    assert det.detect_usage(devices) is devices

    by_uuid = {dev.uuid: dev for dev in devices}
    first = by_uuid[_FIRST_UUID]
    assert first.memory_used == 30000
    assert first.cores_utilization == 0
    assert first.memory_utilization == _EXPECTED_REFRESHED_MEMORY_UTILIZATION
    assert first.temperature == 61
    assert first.power == 26
    assert first.power_used == _EXPECTED_POWER_USED
    assert first.index == 8
    assert first.memory == 32768
    assert first.name == "KS38"


def test_detect_usage_with_devices_skips_visibility_and_minor_queries(
    monkeypatch,
    fake_dlml,
):
    det = DenglinDetector()
    devices = det.detect_info()
    monkeypatch.setenv("DENGLIN_DEVICES", "8,10")
    fake_dlml.calls.clear()
    fake_dlml.records[0].memory_used = 30000

    assert det.detect_usage(devices) is devices

    assert devices[0].memory_used == 30000
    assert [dev.index for dev in devices] == [8, 9, 12]
    assert not any(name == "nvmlDeviceGetMinorNumber" for name, _ in fake_dlml.calls)


def test_detect_usage_without_devices_enumerates_once(fake_dlml):
    devices = DenglinDetector().detect_usage()

    assert devices[0].memory_used == 31145
    assert [name for name, _ in fake_dlml.calls].count("nvmlDeviceGetCount") == 1


def test_detect_composes_inventory_and_usage():
    devices = DenglinDetector().detect()

    assert devices[0].uuid == _FIRST_UUID
    assert devices[0].memory_used == 31145
    assert devices[0].cores_utilization == 91
    assert [dev.memory_utilization for dev in devices] == [95.05, 95.0, 0.89]


def test_combined_detection_caches_identity_without_usage(fake_dlml):
    det = DenglinDetector()
    with_usage = det.detect(usage=True)
    fake_dlml.calls.clear()

    without_usage = det.detect(usage=False)

    assert with_usage[0].memory_used == 31145
    assert without_usage[0].memory_used == 0
    assert without_usage[0].cores_utilization == 0
    assert without_usage[0].memory_utilization == 0
    assert without_usage[0].temperature is None
    assert without_usage[0].power_used is None
    assert fake_dlml.calls == []


def test_failed_combined_refresh_uses_stale_identity_without_usage_retry(
    monkeypatch,
    fake_dlml,
):
    det = DenglinDetector()
    det.detect()
    state = _IDENTITY_CACHE.state(ManufacturerEnum.DENGLIN)
    state.entry.expires_at = 0
    fake_dlml.errors["nvmlDeviceGetCount"] = denglin.pydlml.DLMLError(
        denglin.pydlml.NVML_ERROR_TIMEOUT,
    )

    def unexpected_usage_refresh(_devices):
        msg = "A failed combined refresh must not retry usage"
        raise AssertionError(msg)

    monkeypatch.setattr(det, "detect_usage", unexpected_usage_refresh)

    devices = det.detect()

    assert [dev.index for dev in devices] == [8, 9, 12]
    assert devices[0].memory_used == 0
    assert [name for name, _ in fake_dlml.calls].count("nvmlDeviceGetCount") == 2


def test_numa_lookup_normalizes_dlml_bdf(monkeypatch):
    bdfs = []

    def fake_get_numa_node_by_bdf(bdf):
        bdfs.append(bdf)
        return "0"

    monkeypatch.setattr(denglin, "get_numa_node_by_bdf", fake_get_numa_node_by_bdf)

    DenglinDetector().detect_info()

    assert bdfs == [
        "0000:25:00.0",
        "0000:26:00.0",
        "0000:2b:00.0",
    ]


def test_numa_lookup_accepts_bdf_without_domain():
    assert denglin._normalize_bdf_for_sysfs("25:00.0") == "0000:25:00.0"
    assert denglin._normalize_bdf_for_sysfs("00000000:2B:00.0") == "0000:2b:00.0"


def test_disabled_health_check_reports_healthy_in_table():
    devices = DenglinDetector().detect_info()

    assert all(dev.memory_status is DeviceMemoryStatusEnum.HEALTHY for dev in devices)
    table = format_devices_table(devices)
    assert table.count("OK") == len(devices)
    assert "ERR" not in table


def test_enabled_health_check_without_health_data_reports_healthy(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK", False)

    devices = DenglinDetector().detect_info()

    assert all(dev.memory_status is DeviceMemoryStatusEnum.HEALTHY for dev in devices)


def test_contiguous_host_inventory_filters_selected_indexes(monkeypatch, fake_dlml):
    fake_dlml.records = [
        _record(0, _FIRST_UUID),
        _record(1, _SECOND_UUID),
        _record(2, _THIRD_UUID),
    ]
    fake_dlml.minor_numbers = {0: 0, 1: 1, 2: 2}
    monkeypatch.setenv("DENGLIN_DEVICES", "1,2")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [1, 2]
    assert [dev.appendix["card_id"] for dev in devices] == [1, 2]


def test_matching_count_does_not_relabel_host_devices(monkeypatch, fake_dlml):
    fake_dlml.records = [
        _record(0, _FIRST_UUID),
        _record(1, _SECOND_UUID),
        _record(2, _THIRD_UUID),
    ]
    fake_dlml.minor_numbers = {0: 0, 1: 1, 2: 2}
    monkeypatch.setenv("DENGLIN_DEVICES", "0,1,5")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [0, 1]
    assert [dev.appendix["card_id"] for dev in devices] == [0, 1]


def test_out_of_range_visibility_does_not_fabricate_indexes(monkeypatch, fake_dlml):
    fake_dlml.minor_numbers = {0: 0, 1: 1, 2: 2}
    monkeypatch.setenv("DENGLIN_DEVICES", "8,9,12")

    assert DenglinDetector().detect_info() == []


@pytest.mark.parametrize(
    "visible, expected",
    [("8,10", [8, 10]), ("10,8", [10, 8])],
)
def test_dlrt_uses_physical_minor_numbers(monkeypatch, fake_dlml, visible, expected):
    fake_dlml.records = fake_dlml.records[:2]
    fake_dlml.minor_numbers = {0: 8, 1: 10}
    monkeypatch.setenv("DENGLIN_DEVICES", visible)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == expected
    assert [dev.appendix["card_id"] for dev in devices] == expected
    minor_calls = [
        handle for name, handle in fake_dlml.calls if name == "nvmlDeviceGetMinorNumber"
    ]
    assert minor_calls == [0, 1]


def test_dlrt_restores_minor_number_when_requested_index_overlaps_local(
    monkeypatch,
    fake_dlml,
):
    fake_dlml.records = fake_dlml.records[:2]
    fake_dlml.minor_numbers = {0: 1, 1: 8}
    monkeypatch.setenv("DENGLIN_DEVICES", "1")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [1]
    assert [dev.uuid for dev in devices] == [_FIRST_UUID]
    assert devices[0].appendix["card_id"] == 1


def test_missing_minor_number_does_not_fabricate_indexes(monkeypatch, fake_dlml):
    fake_dlml.records = fake_dlml.records[:2]
    fake_dlml.minor_numbers = {}
    fake_dlml.errors["nvmlDeviceGetMinorNumber"] = denglin.pydlml.DLMLError(
        denglin.pydlml.NVML_ERROR_GPU_IS_LOST,
    )
    monkeypatch.setenv("DENGLIN_DEVICES", "8,10")

    assert DenglinDetector().detect_info() == []


def test_missing_minor_number_skips_device_without_visibility_filter(fake_dlml):
    fake_dlml.minor_numbers = {1: 9, 2: 12}
    fake_dlml.errors[("nvmlDeviceGetMinorNumber", 0)] = denglin.pydlml.DLMLError(
        denglin.pydlml.NVML_ERROR_GPU_IS_LOST,
    )

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [9, 12]
    assert [dev.uuid for dev in devices] == [_SECOND_UUID, _THIRD_UUID]


def test_unsupported_minor_number_query_is_not_hidden(fake_dlml):
    fake_dlml.minor_numbers = {}

    with pytest.raises(denglin.pydlml.DLMLError) as exc_info:
        DenglinDetector().detect_info()

    assert exc_info.value.value == denglin.pydlml.NVML_ERROR_NOT_SUPPORTED


def test_duplicate_minor_numbers_are_rejected(monkeypatch, fake_dlml):
    fake_dlml.records = fake_dlml.records[:2]
    fake_dlml.minor_numbers = {0: 8, 1: 8}
    monkeypatch.setenv("DENGLIN_DEVICES", "8,10")

    with pytest.raises(RuntimeError, match="Duplicate DLML physical minor numbers"):
        DenglinDetector().detect_info()


def test_partial_host_inventory_keeps_known_physical_indexes(monkeypatch, fake_dlml):
    fake_dlml.records = fake_dlml.records[:2]
    fake_dlml.minor_numbers = {0: 8, 1: 9}
    monkeypatch.setenv("DENGLIN_DEVICES", "8,9,12")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 9]
    assert [dev.appendix["card_id"] for dev in devices] == [8, 9]


def test_visibility_filter_preserves_requested_order(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "12,8")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [12, 8]
    assert [dev.uuid for dev in devices] == [_THIRD_UUID, _FIRST_UUID]


def test_visibility_filter_logs_excluded_devices(monkeypatch, caplog):
    caplog.set_level(logging.DEBUG, logger=denglin.__name__)
    monkeypatch.setenv("DENGLIN_DEVICES", "8,99")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8]
    assert "visibility filter" in caplog.text
    assert "unavailable from DLML: [99]" in caplog.text


def test_intentional_visibility_filter_logs_exclusion_at_debug(monkeypatch, caplog):
    caplog.set_level(logging.DEBUG, logger=denglin.__name__)
    monkeypatch.setenv("DENGLIN_DEVICES", "8")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8]
    assert "excluded 2 device(s) outside the requested indexes" in caplog.text
    assert "unavailable" not in caplog.text
    assert not any(record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.parametrize(
    "value",
    [
        "GPU-6b2c1c4e-8c1e-4dc7-abc2-a2a1a3a4a5a6",
        "GPU-abc,8",
        "",
        "-1",
        "0,1",
    ],
)
def test_cuda_visible_devices_does_not_filter_denglin_inventory(monkeypatch, value):
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", value)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 9, 12]


@pytest.mark.parametrize("value", ["", "-1"])
def test_denglin_devices_can_select_no_devices(monkeypatch, value):
    monkeypatch.setenv("DENGLIN_DEVICES", value)

    assert DenglinDetector().detect_info() == []


def test_no_devices_skips_dlml_enumeration(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "")

    def unexpected_query():
        msg = "DLML should not enumerate when no devices are requested"
        raise AssertionError(msg)

    monkeypatch.setattr(denglin.pydlml, "nvmlDeviceGetCount", unexpected_query)

    assert DenglinDetector().detect_info() == []


@pytest.mark.parametrize("value", ["all", "ALL", " All "])
def test_denglin_devices_all_is_case_insensitive(monkeypatch, value):
    monkeypatch.setenv("DENGLIN_DEVICES", value)

    assert [dev.index for dev in DenglinDetector().detect_info()] == [8, 9, 12]


@pytest.mark.parametrize("value", ["GPU-abc", "0,,1", "3-1", "abc"])
def test_invalid_denglin_devices_is_rejected(monkeypatch, value):
    monkeypatch.setenv("DENGLIN_DEVICES", value)

    with pytest.raises(RuntimeError, match="Invalid Denglin device visibility"):
        DenglinDetector().detect_info()


def test_slurm_environment_does_not_filter_denglin_inventory(monkeypatch):
    monkeypatch.setenv("SLURM_JOB_ID", "1234")
    monkeypatch.setenv("SLURM_JOB_GPUS", "0,1")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 9, 12]


def test_slurm_without_gpu_list_respects_denglin_devices(monkeypatch):
    monkeypatch.setenv("SLURM_JOB_ID", "1234")
    monkeypatch.setenv("DENGLIN_DEVICES", "8,12")
    monkeypatch.delenv("SLURM_JOB_GPUS", raising=False)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 12]


def test_duplicate_device_identity_is_rejected(fake_dlml):
    fake_dlml.records[1].uuid = fake_dlml.records[0].uuid

    with pytest.raises(RuntimeError, match="Duplicate DLML device identity"):
        DenglinDetector().detect_info()


@pytest.mark.parametrize("field", ["name", "uuid", "memory"])
def test_malformed_device_is_skipped(fake_dlml, caplog, field):
    caplog.set_level(logging.DEBUG, logger=denglin.__name__)
    setattr(fake_dlml.records[0], field, 0 if field == "memory" else "")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [9, 12]
    assert "Skipping Denglin device" in caplog.text


@pytest.mark.parametrize(
    "method, usage",
    [
        ("nvmlDeviceGetHandleByIndex", False),
        ("nvmlDeviceGetName", False),
        ("nvmlDeviceGetUUID", False),
        ("nvmlDeviceGetPciInfo", False),
        ("nvmlDeviceGetMemoryInfo", False),
        ("nvmlDeviceGetUtilizationRates", True),
    ],
)
def test_unqueryable_device_is_skipped(fake_dlml, method, usage):
    fake_dlml.errors[(method, 0)] = denglin.pydlml.DLMLError(
        denglin.pydlml.NVML_ERROR_GPU_IS_LOST,
    )

    devices = DenglinDetector().detect(usage=usage)

    assert [dev.index for dev in devices] == [9, 12]
    assert [dev.uuid for dev in devices] == [_SECOND_UUID, _THIRD_UUID]


@pytest.mark.parametrize(
    "error_value",
    [
        denglin.pydlml.NVML_ERROR_NO_PERMISSION,
        denglin.pydlml.NVML_ERROR_NOT_SUPPORTED,
    ],
)
def test_driver_level_device_query_error_is_not_swallowed(fake_dlml, error_value):
    fake_dlml.errors[("nvmlDeviceGetMemoryInfo", 0)] = denglin.pydlml.DLMLError(
        error_value,
    )

    with pytest.raises(denglin.pydlml.DLMLError) as exc_info:
        DenglinDetector().detect_info()

    assert exc_info.value.value == error_value


def test_unqueryable_usage_does_not_hide_other_devices(fake_dlml):
    det = DenglinDetector()
    devices = det.detect_info()
    fake_dlml.errors[("nvmlDeviceGetMemoryInfo", 0)] = denglin.pydlml.DLMLError(
        denglin.pydlml.NVML_ERROR_GPU_IS_LOST,
    )

    det.detect_usage(devices)

    assert devices[0].memory_used == 0
    assert devices[1].memory_used == 31129
    assert devices[2].memory_used == 292


def test_unsupported_usage_query_error_is_not_swallowed(fake_dlml):
    det = DenglinDetector()
    devices = det.detect_info()
    fake_dlml.errors[("nvmlDeviceGetMemoryInfo", 0)] = denglin.pydlml.DLMLError(
        denglin.pydlml.NVML_ERROR_NOT_SUPPORTED,
    )

    with pytest.raises(denglin.pydlml.DLMLError) as exc_info:
        det.detect_usage(devices)

    assert exc_info.value.value == denglin.pydlml.NVML_ERROR_NOT_SUPPORTED


def test_negative_usage_metrics_are_clamped(fake_dlml):
    fake_dlml.records[0].memory_used = -1
    fake_dlml.records[0].utilization = -1

    devices = DenglinDetector().detect_usage()

    assert devices[0].memory_used == 0
    assert devices[0].cores_utilization == 0
    assert devices[0].memory_utilization == 0


def test_negative_optional_power_is_clamped(monkeypatch, fake_dlml):
    _enable_metrics(monkeypatch)
    fake_dlml.records[0].power = -1
    fake_dlml.records[0].power_used = -1

    devices = DenglinDetector().detect()

    assert devices[0].power == 0
    assert devices[0].power_used == 0


def test_optional_metrics_are_skipped_by_default(fake_dlml):
    devices = DenglinDetector().detect()

    assert devices[0].memory_used == 31145
    assert devices[0].temperature is None
    assert devices[0].power is None
    assert devices[0].power_used is None
    assert not any(
        name
        in {
            "nvmlDeviceGetTemperature",
            "nvmlDeviceGetPowerManagementDefaultLimit",
            "nvmlDeviceGetPowerUsage",
        }
        for name, _ in fake_dlml.calls
    )


def test_unavailable_optional_metrics_do_not_hide_usage(monkeypatch, fake_dlml):
    _enable_metrics(monkeypatch)
    for name in (
        "nvmlDeviceGetTemperature",
        "nvmlDeviceGetPowerManagementDefaultLimit",
        "nvmlDeviceGetPowerUsage",
    ):
        fake_dlml.errors[name] = denglin.pydlml.DLMLError(
            denglin.pydlml.NVML_ERROR_NOT_SUPPORTED,
        )

    devices = DenglinDetector().detect()

    assert devices[0].memory_used == 31145
    assert devices[0].temperature is None
    assert devices[0].power is None
    assert devices[0].power_used is None


def test_pci_detection_uses_denglin_vendor_and_coprocessor_class(monkeypatch):
    calls = []

    def get_devices(vendor, class_prefix):
        calls.append((vendor, class_prefix))
        return [SimpleNamespace(address="0000:25:00.0")]

    monkeypatch.setattr(denglin, "get_pci_devices", get_devices)
    _DETECT_PCI_DEVICES.cache_clear()
    try:
        devices = _DETECT_PCI_DEVICES()
    finally:
        _DETECT_PCI_DEVICES.cache_clear()

    assert list(devices) == ["0000:25:00.0"]
    assert calls == [("0x1e27", "0x0b")]


def test_support_check_rejects_missing_denglin_pci_devices(monkeypatch):
    monkeypatch.setattr(DenglinDetector, "detect_pci_devices", staticmethod(dict))
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK", False)
    monkeypatch.setattr(
        denglin.pydlml,
        "nvmlInit",
        lambda: pytest.fail("DLML should not initialize without Denglin PCI devices"),
    )
    _IS_SUPPORTED.cache_clear()
    try:
        assert not _IS_SUPPORTED()
    finally:
        _IS_SUPPORTED.cache_clear()


def test_support_check_initializes_dlml_after_finding_pci_devices(
    monkeypatch,
    fake_dlml,
):
    monkeypatch.setattr(
        DenglinDetector,
        "detect_pci_devices",
        staticmethod(lambda: {"0000:25:00.0": SimpleNamespace()}),
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK", False)
    _IS_SUPPORTED.cache_clear()
    try:
        assert _IS_SUPPORTED()
    finally:
        _IS_SUPPORTED.cache_clear()

    assert ("nvmlInit", None) in fake_dlml.calls


def test_support_check_handles_dlml_initialization_failure(monkeypatch):
    monkeypatch.setattr(
        DenglinDetector,
        "detect_pci_devices",
        staticmethod(lambda: {"0000:25:00.0": SimpleNamespace()}),
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK", False)

    def fail_init():
        raise denglin.pydlml.DLMLError(denglin.pydlml.NVML_ERROR_LIBRARY_NOT_FOUND)

    monkeypatch.setattr(denglin.pydlml, "nvmlInit", fail_init)
    _IS_SUPPORTED.cache_clear()
    try:
        assert not _IS_SUPPORTED()
    finally:
        _IS_SUPPORTED.cache_clear()


def test_topology_reports_numa_and_cpu_affinities(monkeypatch):
    monkeypatch.setattr(
        denglin,
        "map_numa_node_to_cpu_affinity",
        lambda numa: "0-3" if numa == "0" else "",
    )

    topology = DenglinDetector().get_topology()

    assert topology.manufacturer is ManufacturerEnum.DENGLIN
    assert topology.devices_numa_affinities == ["0", "0", "0"]
    assert topology.devices_cpu_affinities == ["0-3", "0-3", "0-3"]
    assert topology.devices_distances == [[0, 0, 0]] * 3


@pytest.mark.parametrize("target", ["auto", "denglin"])
def test_detect_devices_routes_denglin_errors(monkeypatch, target):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT", target)

    def fail_detection(*_args, **_kwargs):
        msg = "test detection failure"
        raise RuntimeError(msg)

    monkeypatch.setattr(DenglinDetector, "detect", fail_detection)

    if target == "denglin":
        with pytest.raises(RuntimeError, match="test detection failure"):
            detect_devices(manufacturer=ManufacturerEnum.DENGLIN)
    else:
        assert detect_devices(manufacturer=ManufacturerEnum.DENGLIN) == []


def test_denglin_is_registered():
    assert ManufacturerEnum.DENGLIN in available_manufacturers()
    assert "dl" in available_backends()
    assert backend_to_manufacturer("dl") is ManufacturerEnum.DENGLIN
    assert DenglinDetector().backend == "dl"
    assert (
        envs.GPUSTACK_RUNTIME_DETECT_BACKEND_MAP_RESOURCE_KEY["dl"]
        == "denglinai.com/devices"
    )
