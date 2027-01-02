from __future__ import annotations as __future_annotations__

import logging

from gpustack_runtime.deployer.cdi import kunlunxin as cdi_kunlunxin
from gpustack_runtime.deployer.cdi.__types__ import ConfigDeviceNode
from gpustack_runtime.deployer.cdi.kunlunxin import KunlunxinGenerator
from gpustack_runtime.detector import Device, ManufacturerEnum


def _kunlunxin_devices() -> list[Device]:
    return [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=0,
            name="P800 PCIe",
            uuid="XPU-00000000-0000-0000-0000-000000000001",
            appendix={"minor_number": 0, "bdf": "0000:07:00.0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=1,
            name="P800 PCIe",
            uuid="XPU-00000000-0000-0000-0000-000000000002",
            appendix={"minor_number": 2, "bdf": "0000:3b:00.0"},
        ),
    ]


def _patch_device_nodes(monkeypatch, nodes: dict[str, ConfigDeviceNode | None]):
    monkeypatch.setattr(
        cdi_kunlunxin,
        "device_to_cdi_device_node",
        lambda path, **_: nodes.get(path),
    )


def test_missing_xpuctrl_returns_none(monkeypatch):
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpu0": ConfigDeviceNode(path="/dev/xpu0", major=240, minor=0),
            "/dev/xpu2": ConfigDeviceNode(path="/dev/xpu2", major=240, minor=2),
        },
    )
    assert KunlunxinGenerator().generate(_kunlunxin_devices()) is None


def test_valid_cards_emit_xpuctrl_device_nodes_and_no_void_env(monkeypatch):
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
            "/dev/xpu0": ConfigDeviceNode(path="/dev/xpu0", major=240, minor=0),
            "/dev/xpu2": ConfigDeviceNode(path="/dev/xpu2", major=240, minor=2),
        },
    )

    config = KunlunxinGenerator().generate(_kunlunxin_devices())
    assert config is not None
    assert config.kind == "kunlunxin.com/xpu"
    assert config.container_edits is not None
    assert [n.path for n in config.container_edits.device_nodes] == ["/dev/xpuctrl"]
    assert not config.container_edits.env

    names = [d.name for d in config.devices]
    assert names == [
        "0",
        "XPU-00000000-0000-0000-0000-000000000001",
        "1",
        "XPU-00000000-0000-0000-0000-000000000002",
        "all",
    ]
    by_name = {d.name: d for d in config.devices}
    assert [n.path for n in by_name["0"].container_edits.device_nodes] == ["/dev/xpu0"]
    assert [n.path for n in by_name["1"].container_edits.device_nodes] == ["/dev/xpu2"]
    assert [n.path for n in by_name["all"].container_edits.device_nodes] == [
        "/dev/xpu0",
        "/dev/xpu2",
    ]


def test_include_all_devices_false_omits_all_entry(monkeypatch):
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
            "/dev/xpu0": ConfigDeviceNode(path="/dev/xpu0", major=240, minor=0),
            "/dev/xpu2": ConfigDeviceNode(path="/dev/xpu2", major=240, minor=2),
        },
    )

    config = KunlunxinGenerator().generate(
        _kunlunxin_devices(),
        include_all_devices=False,
    )
    assert config is not None
    assert "all" not in [d.name for d in config.devices]


def test_skips_invalid_minor_and_minor_mismatch(monkeypatch, caplog):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=0,
            name="P800 PCIe",
            uuid="XPU-255",
            appendix={"minor_number": 255},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=1,
            name="P800 PCIe",
            uuid="XPU-MISMATCH",
            appendix={"minor_number": 1},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=2,
            name="P800 PCIe",
            uuid="XPU-VALID",
            appendix={"minor_number": 2},
        ),
    ]
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
            "/dev/xpu255": ConfigDeviceNode(path="/dev/xpu255", major=240, minor=255),
            "/dev/xpu1": ConfigDeviceNode(path="/dev/xpu1", major=240, minor=9),
            "/dev/xpu2": ConfigDeviceNode(path="/dev/xpu2", major=240, minor=2),
        },
    )

    caplog.set_level(logging.WARNING, logger=cdi_kunlunxin.__name__)
    config = KunlunxinGenerator().generate(devices)
    assert config is not None
    assert [d.name for d in config.devices] == ["2", "XPU-VALID", "all"]
    assert "minor" in caplog.text.lower()


def test_deduplicates_empty_and_colliding_uuids(monkeypatch):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=0,
            name="P800 PCIe",
            uuid="",
            appendix={"minor_number": 0},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=1,
            name="P800 PCIe",
            uuid="1",
            appendix={"minor_number": 1},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=2,
            name="P800 PCIe",
            uuid="all",
            appendix={"minor_number": 2},
        ),
    ]
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
            "/dev/xpu0": ConfigDeviceNode(path="/dev/xpu0", major=240, minor=0),
            "/dev/xpu1": ConfigDeviceNode(path="/dev/xpu1", major=240, minor=1),
            "/dev/xpu2": ConfigDeviceNode(path="/dev/xpu2", major=240, minor=2),
        },
    )

    config = KunlunxinGenerator().generate(devices)
    assert config is not None
    names = [d.name for d in config.devices]
    assert len(names) == len(set(names))
    assert names == ["0", "1", "2", "all"]


def test_fallback_to_device_index_when_minor_absent_and_filters_other_vendors(
    monkeypatch,
):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.NVIDIA,
            index=0,
            name="H100",
            uuid="GPU-0",
            appendix={"minor_number": 0},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=3,
            name="P800 PCIe",
            uuid="XPU-3",
            appendix=None,
        ),
    ]
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
            "/dev/xpu3": ConfigDeviceNode(path="/dev/xpu3", major=240, minor=3),
        },
    )

    config = KunlunxinGenerator().generate(devices)
    assert config is not None
    assert [d.name for d in config.devices] == ["3", "XPU-3", "all"]


def test_generate_uses_detect_devices_when_none_given(monkeypatch):
    monkeypatch.setattr(
        cdi_kunlunxin,
        "detect_devices",
        lambda manufacturer: _kunlunxin_devices()
        if manufacturer is ManufacturerEnum.KUNLUNXIN
        else [],
    )
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
            "/dev/xpu0": ConfigDeviceNode(path="/dev/xpu0", major=240, minor=0),
            "/dev/xpu2": ConfigDeviceNode(path="/dev/xpu2", major=240, minor=2),
        },
    )

    config = KunlunxinGenerator().generate()
    assert config is not None
    assert config.kind == "kunlunxin.com/xpu"


def test_falls_back_to_index_when_minor_number_is_explicitly_none(monkeypatch):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=2,
            name="P800 PCIe",
            uuid="XPU-NONE-MINOR",
            appendix={"minor_number": None},
        ),
    ]
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
            "/dev/xpu2": ConfigDeviceNode(path="/dev/xpu2", major=240, minor=2),
        },
    )

    config = KunlunxinGenerator().generate(devices)
    assert config is not None
    assert [d.name for d in config.devices] == ["2", "XPU-NONE-MINOR", "all"]
    assert config.devices[0].container_edits.device_nodes[0].path == "/dev/xpu2"


def test_returns_none_when_no_card_nodes_exist(monkeypatch):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=0,
            name="P800 PCIe",
            uuid="XPU-NONE-MINOR",
            appendix={"minor_number": None},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=1,
            name="P800 PCIe",
            uuid="XPU-MISSING-NODE",
            appendix={"minor_number": 1},
        ),
    ]
    _patch_device_nodes(
        monkeypatch,
        {
            "/dev/xpuctrl": ConfigDeviceNode(path="/dev/xpuctrl", major=240, minor=255),
        },
    )

    assert KunlunxinGenerator().generate(devices) is None
