from __future__ import annotations as __future_annotations__

from gpustack_runtime.deployer.cdi import enflame as cdi_enflame
from gpustack_runtime.deployer.cdi.__types__ import ConfigDeviceNode
from gpustack_runtime.deployer.cdi.enflame import EnflameGenerator
from gpustack_runtime.detector import Device, ManufacturerEnum


def _fake_nodes(
    monkeypatch,
    *,
    ctl: bool = True,
    present_minors: set[int] | None = None,
):
    seen_paths: list[str] = []

    def _fake_device_to_cdi_device_node(path: str, **_kwargs):
        seen_paths.append(path)
        if path == "/dev/gcuctl":
            return (
                ConfigDeviceNode(path=path, type_="c", major=243, minor=255)
                if ctl
                else None
            )
        if path.startswith("/dev/gcu"):
            minor = int(path.removeprefix("/dev/gcu"))
            if present_minors is not None and minor not in present_minors:
                return None
            return ConfigDeviceNode(path=path, type_="c", major=243, minor=minor)
        return None

    monkeypatch.setattr(
        cdi_enflame,
        "device_to_cdi_device_node",
        _fake_device_to_cdi_device_node,
    )
    return seen_paths


def test_returns_none_when_gcuctl_missing(monkeypatch):
    _fake_nodes(monkeypatch, ctl=False)
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="GCU S60",
            uuid="GCU-0",
            appendix={"minor_number": 0},
        ),
    ]

    assert EnflameGenerator().generate(devices) is None


def test_emits_gcuctl_env_void_and_device_nodes(monkeypatch):
    seen_paths = _fake_nodes(monkeypatch, ctl=True, present_minors={0, 1})
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="GCU S60",
            uuid="GCU-0",
            appendix={"minor_number": 0},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=1,
            name="GCU S60",
            uuid="GCU-1",
            appendix={"minor_number": 1},
        ),
    ]

    config = EnflameGenerator().generate(devices, include_all_devices=True)
    assert config is not None
    assert config.kind == "enflame.com/gcu"
    assert config.container_edits is not None
    assert config.container_edits.env == ["ENFLAME_VISIBLE_DEVICES=void"]
    assert [n.path for n in config.container_edits.device_nodes] == ["/dev/gcuctl"]
    assert "/dev/gcu0" in seen_paths
    assert "/dev/gcu1" in seen_paths

    by_name = {d.name: d for d in config.devices}
    assert len(by_name) == len(config.devices)
    assert list(by_name.keys()) == ["0", "GCU-0", "1", "GCU-1", "all"]
    assert [n.path for n in by_name["0"].container_edits.device_nodes] == ["/dev/gcu0"]
    assert [n.path for n in by_name["GCU-1"].container_edits.device_nodes] == [
        "/dev/gcu1",
    ]
    assert [n.path for n in by_name["all"].container_edits.device_nodes] == [
        "/dev/gcu0",
        "/dev/gcu1",
    ]


def test_swapped_minor_no_duplicate_names_and_never_uses_index(monkeypatch):
    _fake_nodes(monkeypatch, ctl=True, present_minors={0, 1})
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="GCU S60",
            uuid="GCU-0",
            appendix={"minor_number": 1},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=1,
            name="GCU S60",
            uuid="GCU-1",
            appendix={"minor_number": 0},
        ),
    ]

    config = EnflameGenerator().generate(devices)
    assert config is not None

    names = [d.name for d in config.devices]
    assert len(names) == len(set(names))
    assert names == ["1", "GCU-0", "0", "GCU-1", "all"]

    by_name = {d.name: d for d in config.devices}
    assert [n.path for n in by_name["1"].container_edits.device_nodes] == ["/dev/gcu1"]
    assert [n.path for n in by_name["0"].container_edits.device_nodes] == ["/dev/gcu0"]


def test_shifted_minor_never_emits_dev_index_name(monkeypatch):
    _fake_nodes(monkeypatch, ctl=True, present_minors={2})
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="GCU S60",
            uuid="GCU-0",
            appendix={"minor_number": 2},
        ),
    ]

    config = EnflameGenerator().generate(devices, include_all_devices=False)
    assert config is not None

    names = [d.name for d in config.devices]
    assert names == ["2", "GCU-0"]
    assert "0" not in names
    assert "all" not in names


def test_falls_back_to_index_when_minor_absent_and_deduplicates_uuid(monkeypatch):
    _fake_nodes(monkeypatch, ctl=True, present_minors={1, 3})
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=1,
            name="GCU S60",
            uuid="1",  # collides with str(minor)
            appendix=None,
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=3,
            name="GCU S60",
            uuid="",  # empty UUID skipped
            appendix={"minor_number": None},
        ),
    ]

    config = EnflameGenerator().generate(devices, include_all_devices=True)
    assert config is not None
    names = [d.name for d in config.devices]
    assert names == ["1", "3", "all"]


def test_missing_device_nodes_skips_card_and_filters_manufacturer(monkeypatch):
    _fake_nodes(monkeypatch, ctl=True, present_minors={1})
    devices = [
        Device(
            manufacturer=ManufacturerEnum.NVIDIA,
            index=0,
            name="RTX 4090",
            uuid="GPU-0",
            appendix={"minor_number": 0},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="GCU S60",
            uuid="GCU-0",
            appendix={"minor_number": 0},  # /dev/gcu0 missing
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=1,
            name="GCU S60",
            uuid="GCU-1",
            appendix={"minor_number": 1},
        ),
    ]

    config = EnflameGenerator().generate(devices, include_all_devices=False)
    assert config is not None
    assert [d.name for d in config.devices] == ["1", "GCU-1"]

    # If all Enflame cards lack /dev/gcu<minor>, returns None.
    _fake_nodes(monkeypatch, ctl=True, present_minors=set())
    assert EnflameGenerator().generate(devices) is None
    assert EnflameGenerator().generate([]) is None


def test_generate_auto_detects_when_devices_is_none(monkeypatch):
    _fake_nodes(monkeypatch, ctl=True, present_minors={0})
    detected = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="GCU S60",
            uuid="GCU-0",
            appendix={"minor_number": 0},
        ),
    ]
    monkeypatch.setattr(
        cdi_enflame,
        "detect_devices",
        lambda manufacturer=None: (
            detected if manufacturer is ManufacturerEnum.ENFLAME else []
        ),
    )

    config = EnflameGenerator().generate()
    assert config is not None
    assert [d.name for d in config.devices] == ["0", "GCU-0", "all"]
