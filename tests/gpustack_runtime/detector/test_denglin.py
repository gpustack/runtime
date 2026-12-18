# The subprocess and parser tests replace private vendor-tool boundaries.
# ruff: noqa: SLF001

from __future__ import annotations

import logging
import subprocess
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
    DeviceMemoryStatusEnum,
    ManufacturerEnum,
)
from gpustack_runtime.detector.denglin import DenglinDetector

_FIRST_UUID = "GPU-00000000-0000-0000-0000-000000000008"
_SECOND_UUID = "GPU-00000000-0000-0000-0000-000000000009"
_THIRD_UUID = "GPU-00000000-0000-0000-0000-000000000012"
_EXPECTED_POWER_USED = 19.84
_EXPECTED_REFRESHED_MEMORY_UTILIZATION = 91.55
_EXPECTED_MEMORY_UTILIZATION = [95.05, 95.0, 0.89]
_SAMPLE = """8, KS38 QUAD-0, GPU-00000000-0000-0000-0000-000000000008, 2.5.38, 00000000:25:00.0, 32768, 31145, 91
9, KS38 QUAD-1, GPU-00000000-0000-0000-0000-000000000009, 2.5.38, 00000000:26:00.0, 32768, 31129, 87
12, KS38 QUAD-0, GPU-00000000-0000-0000-0000-000000000012, 2.5.38, 00000000:2B:00.0, 32768, 292, 100
"""
_QUERY_DLSMI = denglin._query_dlsmi
_QUERY_DLSMI_OPTIONAL = denglin._query_dlsmi_optional
_QUERY_DLSMI_MINOR_NUMBER = denglin._query_dlsmi_minor_number
_IS_SUPPORTED = DenglinDetector.is_supported
_DETECT_PCI_DEVICES = DenglinDetector.detect_pci_devices


def _sample() -> str:
    return _SAMPLE


def _zero_based_sample(count: int = 3) -> str:
    return "\n".join(
        f"{index},{line.split(',', 1)[1]}"
        for index, line in enumerate(_sample().splitlines()[:count])
    )


def _optional_metrics(include_usage=True):
    metrics = {
        8: {
            "temperature": 61,
            "power": 26,
            "power_used": _EXPECTED_POWER_USED,
        },
        9: {"temperature": 56, "power": 26, "power_used": 19.5},
        12: {"temperature": 43, "power": 26, "power_used": 5.3},
    }
    if include_usage:
        return metrics
    return {index: {"power": values["power"]} for index, values in metrics.items()}


@pytest.fixture(autouse=True)
def _dlsmi_environment(monkeypatch):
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
    monkeypatch.setattr(denglin, "_query_dlsmi", _sample)
    monkeypatch.setattr(denglin, "_query_dlsmi_minor_number", lambda index: index)
    monkeypatch.setattr(
        DenglinDetector,
        "is_supported",
        staticmethod(lambda: True),
    )


def test_detect_info_reports_inventory_without_usage():
    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 9, 12]
    first = devices[0]
    assert first.manufacturer is ManufacturerEnum.DENGLIN
    assert first.name == "KS38 QUAD-0"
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
        "numa": "0",
    }
    assert first.compute_capability is None


def test_detect_usage_merges_metrics_by_uuid(monkeypatch):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS",
        True,
        raising=False,
    )
    monkeypatch.setattr(denglin, "_query_dlsmi_optional", _optional_metrics)
    det = DenglinDetector()
    devices = det.detect_info()
    devices.reverse()
    updated = _sample().replace("31145, 91", "30000, 0")
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: updated)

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
    assert first.name == "KS38 QUAD-0"


def test_detect_usage_with_devices_skips_visibility_and_minor_queries(monkeypatch):
    det = DenglinDetector()
    devices = det.detect_info()
    monkeypatch.setenv("DENGLIN_DEVICES", "8,10")
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi_minor_number",
        lambda _index: pytest.fail("usage polling should not query minor numbers"),
    )
    updated = _sample().replace("31145, 91", "30000, 0")
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: updated)

    assert det.detect_usage(devices) is devices

    assert devices[0].memory_used == 30000
    assert devices[0].cores_utilization == 0
    assert [dev.index for dev in devices] == [8, 9, 12]


def test_detect_usage_without_devices_queries_dlsmi_once(monkeypatch):
    calls = []

    def query_main():
        calls.append("main")
        return _sample()

    monkeypatch.setattr(denglin, "_query_dlsmi", query_main)

    devices = DenglinDetector().detect_usage()

    assert devices[0].memory_used == 31145
    assert calls == ["main"]


def test_detect_composes_inventory_and_usage():
    devices = DenglinDetector().detect()

    assert devices[0].uuid == _FIRST_UUID
    assert devices[0].memory_used == 31145
    assert devices[0].cores_utilization == 91
    assert [dev.memory_utilization for dev in devices] == _EXPECTED_MEMORY_UTILIZATION


@pytest.mark.parametrize(
    "metrics, expected_calls",
    [(False, ["main"]), (True, ["main", "optional"])],
)
def test_detect_uses_one_set_of_dlsmi_queries(
    monkeypatch,
    metrics,
    expected_calls,
):
    calls = []
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS",
        metrics,
        raising=False,
    )

    def query_main():
        calls.append("main")
        return _sample()

    def query_optional(include_usage=True):
        assert include_usage
        calls.append("optional")
        return _optional_metrics()

    monkeypatch.setattr(denglin, "_query_dlsmi", query_main)
    monkeypatch.setattr(denglin, "_query_dlsmi_optional", query_optional)

    devices = DenglinDetector().detect()

    assert devices[0].memory_used == 31145
    assert calls == expected_calls


def test_numa_lookup_normalizes_dlsmi_bdf(monkeypatch):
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


def test_contiguous_host_inventory_filters_selected_indexes(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "1,2")
    monkeypatch.setattr(denglin, "_query_dlsmi", _zero_based_sample)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [1, 2]
    assert [dev.appendix["card_id"] for dev in devices] == [1, 2]


def test_matching_count_does_not_relabel_host_devices(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "0,1,5")
    monkeypatch.setattr(denglin, "_query_dlsmi", _zero_based_sample)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [0, 1]
    assert [dev.appendix["card_id"] for dev in devices] == [0, 1]


def test_out_of_range_visibility_does_not_fabricate_indexes(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "8,9,12")
    monkeypatch.setattr(denglin, "_query_dlsmi", _zero_based_sample)

    assert DenglinDetector().detect_info() == []


@pytest.mark.parametrize(
    "visible, expected",
    [("8,10", [8, 10]), ("10,8", [10, 8])],
)
def test_dlrt_restores_physical_minor_numbers(monkeypatch, visible, expected):
    monkeypatch.setenv("DENGLIN_DEVICES", visible)
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi",
        lambda: _zero_based_sample(count=2),
    )
    queries = []

    def query_minor_number(index):
        queries.append(index)
        return {0: 8, 1: 10}[index]

    monkeypatch.setattr(denglin, "_query_dlsmi_minor_number", query_minor_number)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == expected
    assert [dev.appendix["card_id"] for dev in devices] == expected
    assert queries == [0, 1]


def test_dlrt_restores_minor_numbers_when_requested_index_overlaps_local(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "1")
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi",
        lambda: _zero_based_sample(count=2),
    )
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi_minor_number",
        lambda index: {0: 1, 1: 8}[index],
    )

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [1]
    assert [dev.uuid for dev in devices] == [_FIRST_UUID]
    assert devices[0].appendix["card_id"] == 1


def test_missing_minor_number_does_not_fabricate_indexes(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "8,10")
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi",
        lambda: _zero_based_sample(count=2),
    )
    monkeypatch.setattr(denglin, "_query_dlsmi_minor_number", lambda _index: None)

    assert DenglinDetector().detect_info() == []


def test_duplicate_minor_numbers_are_rejected(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "8,10")
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi",
        lambda: _zero_based_sample(count=2),
    )
    monkeypatch.setattr(denglin, "_query_dlsmi_minor_number", lambda _index: 8)

    with pytest.raises(RuntimeError, match="Duplicate DL-SMI physical minor numbers"):
        DenglinDetector().detect_info()


def test_partial_host_inventory_accepts_prefix_visibility(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "0,1,2")
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi",
        lambda: _zero_based_sample(count=2),
    )

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [0, 1]
    assert [dev.appendix["card_id"] for dev in devices] == [0, 1]


def test_partial_host_inventory_keeps_known_physical_indexes(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "8,9,12")
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi",
        lambda: "\n".join(_sample().splitlines()[:2]),
    )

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
    assert "unavailable from DL-SMI: [99]" in caplog.text


def test_intentional_visibility_filter_logs_exclusion_at_debug(
    monkeypatch,
    caplog,
):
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


def test_no_devices_skips_dlsmi_queries(monkeypatch):
    monkeypatch.setenv("DENGLIN_DEVICES", "")

    def unexpected_query():
        msg = "dlsmi should not run when no devices are requested"
        raise AssertionError(msg)

    monkeypatch.setattr(denglin, "_query_dlsmi", unexpected_query)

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


@pytest.mark.parametrize(
    "output, error",
    [
        ("8, incomplete", "Unexpected dlsmi column count"),
        (_sample() + _sample().splitlines()[0], "Duplicate dlsmi device identity"),
    ],
)
def test_invalid_dlsmi_output_is_rejected(monkeypatch, output, error):
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: output)

    with pytest.raises(RuntimeError, match=error):
        DenglinDetector().detect_info()


@pytest.mark.parametrize(
    "output",
    [
        _sample().replace("32768, 31145", "N/A, 31145", 1),
        _sample().replace(_FIRST_UUID, "", 1),
        _sample().replace("8, KS38", "N/A, KS38", 1),
    ],
)
def test_malformed_device_row_is_skipped(monkeypatch, caplog, output):
    caplog.set_level(logging.DEBUG, logger=denglin.__name__)
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: output)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [9, 12]
    assert "Skipping Denglin device" in caplog.text


def test_csv_parser_preserves_quoted_newline(monkeypatch):
    output = _sample().splitlines()[0].replace("KS38 QUAD-0", '"KS38\nQUAD-0"')
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: output)

    devices = DenglinDetector().detect_info()

    assert len(devices) == 1
    assert devices[0].name == "KS38\nQUAD-0"


def test_dlsmi_nonzero_exit_is_reported(monkeypatch):
    monkeypatch.setattr(
        denglin.subprocess,
        "run",
        lambda *_args, **_kwargs: SimpleNamespace(
            returncode=1,
            stdout="",
            stderr="query failed",
        ),
    )

    with pytest.raises(RuntimeError, match="dlsmi exited with status 1: query failed"):
        _QUERY_DLSMI()


def test_dlsmi_timeout_is_reported(monkeypatch):
    def timeout(*_args, **_kwargs):
        raise subprocess.TimeoutExpired(cmd=["dlsmi"], timeout=15)

    monkeypatch.setattr(denglin.subprocess, "run", timeout)

    with pytest.raises(RuntimeError, match="Failed to execute dlsmi"):
        _QUERY_DLSMI()


def test_dlsmi_non_utf8_output_is_reported(monkeypatch):
    def invalid_output(*_args, **_kwargs):
        msg = "utf-8"
        raise UnicodeDecodeError(msg, b"\xff", 0, 1, "invalid byte")

    monkeypatch.setattr(denglin.subprocess, "run", invalid_output)

    with pytest.raises(RuntimeError, match="Failed to execute dlsmi"):
        _QUERY_DLSMI()


def test_minor_number_query_parses_detailed_output(monkeypatch):
    commands = []

    def query(command, **_kwargs):
        commands.append(command)
        return SimpleNamespace(
            returncode=0,
            stdout="GPU 00000000:25:00.0\n    Minor Number : 8\n",
            stderr="",
        )

    monkeypatch.setattr(denglin.subprocess, "run", query)

    assert _QUERY_DLSMI_MINOR_NUMBER(0) == 8
    assert commands == [["dlsmi", "-q", "-i", "0"]]


def test_optional_query_non_utf8_output_returns_empty(monkeypatch):
    def invalid_output(*_args, **_kwargs):
        msg = "utf-8"
        raise UnicodeDecodeError(msg, b"\xff", 0, 1, "invalid byte")

    monkeypatch.setattr(denglin.subprocess, "run", invalid_output)

    assert _QUERY_DLSMI_OPTIONAL() == {}


def test_optional_query_nonzero_exit_returns_empty(monkeypatch):
    monkeypatch.setattr(
        denglin.subprocess,
        "run",
        lambda *_args, **_kwargs: SimpleNamespace(
            returncode=1,
            stdout="",
            stderr="unsupported field",
        ),
    )

    assert _QUERY_DLSMI_OPTIONAL() == {}


def test_optional_metrics_reject_nonfinite_numbers(monkeypatch):
    monkeypatch.setattr(
        denglin.subprocess,
        "run",
        lambda *_args, **_kwargs: SimpleNamespace(
            returncode=0,
            stdout="8, nan, inf, -inf\n9, 61, 26, 19.5\n",
            stderr="",
        ),
    )

    assert _QUERY_DLSMI_OPTIONAL() == {
        8: {"temperature": None, "power": None, "power_used": None},
        9: {"temperature": 61, "power": 26, "power_used": 19.5},
    }


def test_optional_info_query_only_reads_power_limit(monkeypatch):
    commands = []

    def query(command, **_kwargs):
        commands.append(command)
        return SimpleNamespace(returncode=0, stdout="8, 26\n", stderr="")

    monkeypatch.setattr(denglin.subprocess, "run", query)

    assert _QUERY_DLSMI_OPTIONAL(include_usage=False) == {8: {"power": 26}}
    assert commands[0][1] == "--query-gpu=index,power.limit"


def test_negative_usage_metrics_are_clamped(monkeypatch):
    monkeypatch.setattr(
        denglin,
        "_query_dlsmi",
        lambda: _sample().replace("32768, 31145, 91", "32768, -1, -1", 1),
    )

    devices = DenglinDetector().detect_usage()

    assert devices[0].memory_used == 0
    assert devices[0].cores_utilization == 0
    assert devices[0].memory_utilization == 0


def test_negative_optional_power_is_clamped(monkeypatch):
    monkeypatch.setattr(
        denglin.subprocess,
        "run",
        lambda *_args, **_kwargs: SimpleNamespace(
            returncode=0,
            stdout="8, 61, -1, -1\n",
            stderr="",
        ),
    )

    assert _QUERY_DLSMI_OPTIONAL() == {
        8: {"temperature": 61, "power": 0, "power_used": 0},
    }


def test_optional_metrics_are_skipped_by_default():
    devices = DenglinDetector().detect()

    assert devices[0].memory_used == 31145
    assert devices[0].temperature is None
    assert devices[0].power is None
    assert devices[0].power_used is None


def test_unavailable_optional_metrics_do_not_hide_usage(monkeypatch):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DETECT_DENGLIN_METRICS",
        True,
        raising=False,
    )
    monkeypatch.setattr(denglin, "_query_dlsmi_optional", dict)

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
        denglin,
        "support_command",
        lambda _command: pytest.fail(
            "dlsmi should not run without Denglin PCI devices",
        ),
    )
    _IS_SUPPORTED.cache_clear()
    try:
        assert not _IS_SUPPORTED()
    finally:
        _IS_SUPPORTED.cache_clear()


def test_support_check_uses_dlsmi_after_finding_pci_devices(monkeypatch):
    monkeypatch.setattr(
        DenglinDetector,
        "detect_pci_devices",
        staticmethod(lambda: {"0000:25:00.0": SimpleNamespace()}),
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DETECT_NO_PCI_CHECK", False)
    monkeypatch.setattr(denglin, "support_command", lambda command: command == "dlsmi")
    _IS_SUPPORTED.cache_clear()
    try:
        assert _IS_SUPPORTED()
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
