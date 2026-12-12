from __future__ import annotations

from importlib import resources

import pytest

from gpustack_runtime import envs
from gpustack_runtime.cmds.detector import format_devices_table
from gpustack_runtime.detector import (
    available_backends,
    available_manufacturers,
    backend_to_manufacturer,
    denglin,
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


def _sample() -> str:
    return (
        resources.files("tests.gpustack_runtime.detector.samples")
        .joinpath("denglin_dlsmi.csv")
        .read_text(encoding="utf-8")
    )


def _optional_metrics():
    return {
        8: {
            "temperature": 61,
            "power": 26,
            "power_used": _EXPECTED_POWER_USED,
        },
        9: {"temperature": 56, "power": 26, "power_used": 19.5},
        12: {"temperature": 43, "power": 26, "power_used": 5.3},
    }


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
    monkeypatch.setattr(denglin, "_query_dlsmi_optional", _optional_metrics)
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
        "bdf": "00000000:25:00.0",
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
    det = DenglinDetector()
    devices = det.detect_info()
    devices.reverse()
    updated = _sample().replace("31145, 91, 95", "30000, 0, 0")
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: updated)

    assert det.detect_usage(devices) is devices

    by_uuid = {dev.uuid: dev for dev in devices}
    first = by_uuid[_FIRST_UUID]
    assert first.memory_used == 30000
    assert first.cores_utilization == 0
    assert first.memory_utilization == 0
    assert first.temperature == 61
    assert first.power == 26
    assert first.power_used == _EXPECTED_POWER_USED
    assert first.index == 8
    assert first.memory == 32768
    assert first.name == "KS38 QUAD-0"


def test_detect_composes_inventory_and_usage():
    devices = DenglinDetector().detect()

    assert devices[0].uuid == _FIRST_UUID
    assert devices[0].memory_used == 31145
    assert devices[0].cores_utilization == 91
    assert devices[0].memory_utilization == 95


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


def test_dlrt_restores_physical_indexes_after_local_renumbering(monkeypatch):
    reindexed = "\n".join(
        f"{index},{line.split(',', 1)[1]}"
        for index, line in enumerate(_sample().splitlines())
    )
    monkeypatch.setenv("DENGLIN_DEVICES", "8,9,12")
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: reindexed)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 9, 12]
    assert [dev.appendix["card_id"] for dev in devices] == [8, 9, 12]


def test_dlrt_preserves_nonascending_visibility_order(monkeypatch):
    reindexed = "\n".join(
        f"{index},{line.split(',', 1)[1]}"
        for index, line in enumerate(_sample().splitlines())
    )
    monkeypatch.setenv("DENGLIN_DEVICES", "12,8,9")
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: reindexed)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [12, 8, 9]
    assert [dev.uuid for dev in devices] == [
        _FIRST_UUID,
        _SECOND_UUID,
        _THIRD_UUID,
    ]


def test_contiguous_host_inventory_filters_selected_indexes(monkeypatch):
    host_inventory = "\n".join(
        f"{index},{line.split(',', 1)[1]}"
        for index, line in enumerate(_sample().splitlines())
    )
    monkeypatch.setenv("DENGLIN_DEVICES", "1,2")
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: host_inventory)

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [1, 2]
    assert [dev.appendix["card_id"] for dev in devices] == [1, 2]


def test_dlrt_rejects_renumbered_device_count_mismatch(monkeypatch):
    reindexed = "\n".join(
        f"{index},{line.split(',', 1)[1]}"
        for index, line in enumerate(_sample().splitlines()[:2])
    )
    monkeypatch.setenv("DENGLIN_DEVICES", "8,9,12")
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: reindexed)

    with pytest.raises(
        RuntimeError,
        match=r"expected 3 devices.*DL-SMI returned 2",
    ):
        DenglinDetector().detect_info()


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


def test_slurm_uses_physical_job_gpu_indexes(monkeypatch):
    monkeypatch.setenv("SLURM_JOB_ID", "1234")
    monkeypatch.setenv("SLURM_JOB_GPUS", "8,12")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0,1")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 12]


def test_non_slurm_visible_devices_filter_inventory(monkeypatch):
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "8-9")

    devices = DenglinDetector().detect_info()

    assert [dev.index for dev in devices] == [8, 9]


def test_slurm_requires_physical_job_gpu_list(monkeypatch):
    monkeypatch.setenv("SLURM_JOB_ID", "1234")
    monkeypatch.delenv("SLURM_JOB_GPUS", raising=False)

    with pytest.raises(RuntimeError, match="SLURM_JOB_GPUS is required"):
        DenglinDetector().detect_info()


@pytest.mark.parametrize(
    "output, error",
    [
        ("8, incomplete", "Unexpected dlsmi column count"),
        (_sample() + _sample().splitlines()[0], "Duplicate dlsmi device identity"),
        (
            _sample().replace("32768, 31145", "N/A, 31145", 1),
            "Invalid dlsmi device identity",
        ),
    ],
)
def test_invalid_dlsmi_output_is_rejected(monkeypatch, output, error):
    monkeypatch.setattr(denglin, "_query_dlsmi", lambda: output)

    with pytest.raises(RuntimeError, match=error):
        DenglinDetector().detect_info()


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


def test_denglin_is_registered():
    assert ManufacturerEnum.DENGLIN in available_manufacturers()
    assert "dl" in available_backends()
    assert backend_to_manufacturer("dl") is ManufacturerEnum.DENGLIN
    assert DenglinDetector().backend == "dl"
    assert (
        envs.GPUSTACK_RUNTIME_DETECT_BACKEND_MAP_RESOURCE_KEY["dl"]
        == "denglinai.com/devices"
    )
