from __future__ import annotations

from gpustack_runtime.deployer.cdi import biren as cdi_biren
from gpustack_runtime.deployer.cdi.__types__ import ConfigDeviceNode
from gpustack_runtime.deployer.cdi.biren import BirenGenerator
from gpustack_runtime.detector import Device, ManufacturerEnum


def _fake_cdn_factory(available_paths: set[str]):
    def _fake_cdn(path: str, **_kwargs):
        if path not in available_paths:
            return None
        minor = int(path.rsplit("_", 1)[-1])
        return ConfigDeviceNode(
            path=path,
            type_="c",
            major=240,
            minor=minor,
            permissions="rw",
        )

    return _fake_cdn


def test_biren_generator_emits_card_nodes_uuid_and_all_without_void_env(
    monkeypatch,
):
    monkeypatch.setattr(
        cdi_biren,
        "device_to_cdi_device_node",
        _fake_cdn_factory({"/dev/biren/card_2", "/dev/biren/card_5"}),
    )

    devices = [
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=0,
            name="BR104",
            uuid="GPU-biren-0",
            appendix={"node_id": 2},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=1,
            name="BR100",
            uuid="GPU-biren-1",
            appendix={"node_id": 5},
        ),
        # Non-Biren devices are filtered out.
        Device(
            manufacturer=ManufacturerEnum.NVIDIA,
            index=0,
            name="A100",
            uuid="GPU-nv-0",
        ),
    ]

    cfg = BirenGenerator().generate(devices=devices, include_all_devices=True)

    assert cfg is not None
    assert cfg.kind == "birentech.com/gpu"
    assert cfg.container_edits is None
    assert "BR_PHY_CARDS=void" not in cfg.stringify("yaml")
    assert "BR_PHY_CARDS=void" not in cfg.stringify("json")

    assert [d.name for d in cfg.devices] == [
        "card_2",
        "GPU-biren-0",
        "card_5",
        "GPU-biren-1",
        "all",
    ]
    assert [n.path for n in cfg.devices[0].container_edits.device_nodes] == [
        "/dev/biren/card_2",
    ]
    assert [n.path for n in cfg.devices[2].container_edits.device_nodes] == [
        "/dev/biren/card_5",
    ]
    assert [n.path for n in cfg.devices[4].container_edits.device_nodes] == [
        "/dev/biren/card_2",
        "/dev/biren/card_5",
    ]


def test_biren_generator_include_all_devices_false(monkeypatch):
    monkeypatch.setattr(
        cdi_biren,
        "device_to_cdi_device_node",
        _fake_cdn_factory({"/dev/biren/card_0"}),
    )

    cfg = BirenGenerator().generate(
        devices=[
            Device(
                manufacturer=ManufacturerEnum.BIREN,
                index=0,
                uuid="GPU-biren-0",
                appendix=None,
            ),
        ],
        include_all_devices=False,
    )

    assert cfg is not None
    assert [d.name for d in cfg.devices] == ["card_0", "GPU-biren-0"]


def test_biren_generator_skips_missing_nodes_and_deduplicates_uuids(
    monkeypatch,
):
    monkeypatch.setattr(
        cdi_biren,
        "device_to_cdi_device_node",
        _fake_cdn_factory(
            {
                "/dev/biren/card_0",
                "/dev/biren/card_1",
                "/dev/biren/card_2",
                "/dev/biren/card_3",
            },
        ),
    )

    devices = [
        # Missing /dev/biren/card_9 -> skipped
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=0,
            uuid="GPU-missing",
            appendix={"node_id": 9},
        ),
        # Empty UUID -> only card_0 emitted
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=0,
            uuid="   ",
            appendix={"node_id": 0},
        ),
        # UUID collides with card_1
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=1,
            uuid="card_1",
            appendix={"node_id": 1},
        ),
        # Colliding UUID across two cards -> UUID emitted once
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=2,
            uuid="GPU-dup",
            appendix={"node_id": 2},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=3,
            uuid="GPU-dup",
            appendix={"node_id": 3},
        ),
    ]

    cfg = BirenGenerator().generate(devices=devices, include_all_devices=True)

    assert cfg is not None
    names = [d.name for d in cfg.devices]
    assert names == ["card_0", "card_1", "card_2", "GPU-dup", "card_3", "all"]
    assert len(names) == len(set(names))


def test_biren_generator_skips_all_entry_when_uuid_collides_with_all(
    monkeypatch,
):
    monkeypatch.setattr(
        cdi_biren,
        "device_to_cdi_device_node",
        _fake_cdn_factory({"/dev/biren/card_0"}),
    )

    cfg = BirenGenerator().generate(
        devices=[
            Device(
                manufacturer=ManufacturerEnum.BIREN,
                index=0,
                uuid="all",
                appendix={"node_id": 0},
            ),
        ],
        include_all_devices=True,
    )

    assert cfg is not None
    assert [d.name for d in cfg.devices] == ["card_0", "all"]


def test_biren_generator_returns_none_when_no_nodes_or_devices(monkeypatch):
    monkeypatch.setattr(
        cdi_biren,
        "device_to_cdi_device_node",
        _fake_cdn_factory(set()),
    )

    assert (
        BirenGenerator().generate(
            devices=[
                Device(
                    manufacturer=ManufacturerEnum.BIREN,
                    index=0,
                    uuid="GPU-0",
                    appendix={"node_id": 0},
                ),
            ],
        )
        is None
    )

    monkeypatch.setattr(
        cdi_biren,
        "detect_devices",
        lambda **_kwargs: [],
    )
    assert BirenGenerator().generate(devices=None) is None


def test_biren_generator_warns_on_duplicate_node_id(monkeypatch, caplog):
    monkeypatch.setattr(
        cdi_biren,
        "device_to_cdi_device_node",
        _fake_cdn_factory({"/dev/biren/card_0"}),
    )

    with caplog.at_level("WARNING", logger=cdi_biren.__name__):
        cfg = BirenGenerator().generate(
            devices=[
                Device(
                    manufacturer=ManufacturerEnum.BIREN,
                    index=0,
                    uuid="GPU-0",
                    appendix={"node_id": 0},
                ),
                Device(
                    manufacturer=ManufacturerEnum.BIREN,
                    index=1,
                    uuid="GPU-1",
                    appendix={"node_id": 0},
                ),
            ],
            include_all_devices=False,
        )

    assert cfg is not None
    assert [d.name for d in cfg.devices] == ["card_0", "GPU-0", "GPU-1"]
    assert "duplicate Biren CDI device name card_0" in caplog.text
