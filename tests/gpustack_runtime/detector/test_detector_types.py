from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from gpustack_runtime import envs
from gpustack_runtime.detector import (
    _DETECTORS,
    _DETECTORS_MAP,
    Device,
    DeviceMemoryStatusEnum,
    Devices,
    ManufacturerEnum,
    Topology,
    TopologyDistanceEnum,
    TopologyTierEnum,
    backend_to_manufacturer,
    distance_to_topology_tier,
    get_devices_topologies,
    manufacturer_to_backend,
    mthreads,
    normalize_topology,
    thead,
)
from gpustack_runtime.detector.__types__ import (
    Detector,
    merge_devices_usage,
)
from gpustack_runtime.detector.__utils__ import (
    _load_pci_device_names,
    get_pci_device_name,
)
from gpustack_runtime.detector.mthreads import MThreadsDetector
from gpustack_runtime.detector.thead import THeadDetector

# --------------------------------------------------------------------------- #
# Detector ABC: detect_info / detect_usage / detect composition.               #
# --------------------------------------------------------------------------- #


class _RecordingDetector(Detector):
    """
    A detector recording which query it was asked for, as the vendors behave
    during the expand step: detect_info returns everything, detect_usage
    merges a usage payload in.
    """

    def __init__(
        self,
        devices: Devices | None = None,
        usages: Devices | None = None,
    ):
        super().__init__(ManufacturerEnum.UNKNOWN)
        self.devices = devices
        self.usages = usages
        self.calls: list[str] = []

    @staticmethod
    def is_supported() -> bool:
        return True

    def detect_info(self) -> Devices | None:
        self.calls.append("info")
        return self.devices

    def detect_usage(self, devices: Devices | None = None) -> Devices | None:
        self.calls.append("usage")
        if devices is None:
            devices = self.detect_info()
        return merge_devices_usage(devices, self.usages)


def _device(uuid: str, **kwargs) -> Device:
    device = Device(
        manufacturer=ManufacturerEnum.NVIDIA,
        index=0,
        name="NVIDIA A100-SXM4-40GB",
        uuid=uuid,
        cores=6912,
        memory=40960,
        appendix={},
    )
    for key, value in kwargs.items():
        setattr(device, key, value)
    return device


def _usage(uuid: str, cores_utilization: int = 42) -> Device:
    return Device(
        uuid=uuid,
        cores_utilization=cores_utilization,
        memory_used=1024,
        memory_utilization=2.5,
        memory_status=DeviceMemoryStatusEnum.UNHEALTHY,
        temperature=61,
        power_used=250,
    )


def test_detect_composes_information_then_usage():
    det = _RecordingDetector(devices=[_device("GPU-0")], usages=[_usage("GPU-0")])

    devices = det.detect()

    assert det.calls == ["info", "usage"]
    assert devices[0].cores_utilization == 42
    assert devices[0].power_used == 250


def test_detect_skips_the_usage_query_when_not_asked():
    det = _RecordingDetector(devices=[_device("GPU-0")], usages=[_usage("GPU-0")])

    devices = det.detect(usage=False)

    assert det.calls == ["info"]
    # The information query owns no usage field, so they keep their defaults.
    assert devices[0].cores_utilization == 0
    assert devices[0].power_used is None


def test_detect_reports_the_inventory_when_the_usage_query_fails():
    # A card exists whether or not its metrics can be read. detect_devices logs
    # a raising detector and moves on, so letting this propagate would report no
    # hardware at all on a host whose inventory query just succeeded.
    class _FailingUsageDetector(_RecordingDetector):
        def detect_usage(self, devices: Devices | None = None) -> Devices | None:
            self.calls.append("usage")
            msg = "the driver lost a device mid-pass"
            raise RuntimeError(msg)

    det = _FailingUsageDetector(devices=[_device("GPU-0")])

    devices = det.detect()

    assert det.calls == ["info", "usage"]
    assert [dev.uuid for dev in devices] == ["GPU-0"]
    assert devices[0].cores_utilization == 0


def test_detect_skips_the_usage_query_without_devices():
    for empty in (None, []):
        det = _RecordingDetector(devices=empty)

        assert det.detect() == empty
        assert det.calls == ["info"]


@pytest.mark.parametrize(
    "name, body",
    [
        # Neither query implemented.
        ("_NoQueryDetector", {}),
        # Only the information query: a vendor cannot keep a permissive usage
        # default that makes detect() look like it measured something.
        ("_InfoOnlyDetector", {"detect_info": lambda _self: None}),
        # Only the usage query.
        ("_UsageOnlyDetector", {"detect_usage": lambda _self, devices=None: devices}),
    ],
)
def test_a_detector_skipping_the_split_cannot_be_instantiated(name, body):
    detector_type = type(
        name,
        (Detector,),
        {"is_supported": staticmethod(lambda: True), **body},
    )

    # Both queries are abstract, so a future vendor fails at construction
    # rather than silently returning an unmeasured device at run time.
    with pytest.raises(TypeError):
        detector_type(ManufacturerEnum.UNKNOWN)


def test_a_detector_implementing_both_queries_can_be_instantiated():
    assert _RecordingDetector().detect() is None


# --------------------------------------------------------------------------- #
# merge_devices_usage.                                                        #
# --------------------------------------------------------------------------- #


def test_merge_devices_usage_matches_by_uuid():
    devices = [_device("GPU-0"), _device("GPU-1")]

    # Reversed *and* told apart by their payload: the operator's monitor pass
    # returns its own list and every consumer joins it by device identity,
    # never by index. Identical payloads would leave a positional join, a
    # reversed mapping and a broadcast-to-every-card indistinguishable, so the
    # values have to differ for this to pin anything.
    merge_devices_usage(
        devices,
        [_usage("GPU-1", cores_utilization=7), _usage("GPU-0", cores_utilization=42)],
    )

    assert [dev.cores_utilization for dev in devices] == [42, 7]
    assert [dev.memory_used for dev in devices] == [1024, 1024]
    assert [dev.temperature for dev in devices] == [61, 61]
    assert [dev.memory_status for dev in devices] == [
        DeviceMemoryStatusEnum.UNHEALTHY,
        DeviceMemoryStatusEnum.UNHEALTHY,
    ]


def test_merge_devices_usage_keeps_a_health_verdict_the_usage_never_read():
    # No vendor's health helper returns UNKNOWN -- they answer HEALTHY or
    # UNHEALTHY -- so an entry carrying UNKNOWN never read health, and writing it
    # would erase the information query's verdict. The CLI renders UNKNOWN as
    # ERR too, so the erasure is not even visible as one.
    devices = [_device("GPU-0", memory_status=DeviceMemoryStatusEnum.UNHEALTHY)]
    usage = _usage("GPU-0")
    usage.memory_status = DeviceMemoryStatusEnum.UNKNOWN

    merge_devices_usage(devices, [usage])

    assert devices[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY
    # Every other usage field still merges.
    assert devices[0].cores_utilization == 42
    assert devices[0].temperature == 61


def test_merge_devices_usage_downgrades_a_health_verdict_the_usage_did_read():
    devices = [_device("GPU-0", memory_status=DeviceMemoryStatusEnum.UNHEALTHY)]
    usage = _usage("GPU-0")
    usage.memory_status = DeviceMemoryStatusEnum.HEALTHY

    merge_devices_usage(devices, [usage])

    # A card that recovered must be allowed to say so.
    assert devices[0].memory_status == DeviceMemoryStatusEnum.HEALTHY


def test_merge_devices_usage_drops_an_ambiguous_uuid():
    # A driver answering the same id for every card -- rocm-smi's unique id
    # reporting 0, say -- leaves two cards indistinguishable. Writing either
    # card's metrics onto both is worse than reporting neither, so the merge
    # leaves them with what the information query read.
    devices = [_device("GPU-0"), _device("GPU-0")]

    merge_devices_usage(
        devices,
        [_usage("GPU-0", cores_utilization=7), _usage("GPU-0", cores_utilization=42)],
    )

    assert [dev.cores_utilization for dev in devices] == [0, 0]
    assert [dev.memory_used for dev in devices] == [0, 0]


def test_merge_devices_usage_keeps_the_information_fields():
    devices = [_device("GPU-0")]
    usage = _usage("GPU-0")
    usage.name = "wrong"
    usage.memory = 1
    usage.cores = 1
    usage.index = 7

    merge_devices_usage(devices, [usage])

    assert devices[0].name == "NVIDIA A100-SXM4-40GB"
    assert devices[0].memory == 40960
    assert devices[0].cores == 6912
    assert devices[0].index == 0


def test_merge_devices_usage_merges_the_mig_devices():
    mig_device = {
        "index": 2,
        "name": "1g.5gb",
        "uuid": "MIG-0-0",
        "memory": 4864,
        "cores_utilization": 0,
        "memory_used": 0,
        "memory_status": DeviceMemoryStatusEnum.HEALTHY,
        "appendix": {"sliced": True, "mig": True},
    }
    devices = [_device("GPU-0", appendix={"mig": True, "mig_devices": [mig_device]})]

    merge_devices_usage(devices, [_usage("MIG-0-0"), _usage("GPU-0")])

    assert mig_device["cores_utilization"] == 42
    assert mig_device["memory_used"] == 1024
    assert mig_device["temperature"] == 61
    assert mig_device["memory_status"] == DeviceMemoryStatusEnum.UNHEALTHY
    # The MIG entry stays an appendix entry, and its own fields stay put.
    assert mig_device["name"] == "1g.5gb"
    assert mig_device["memory"] == 4864
    assert devices[0].cores_utilization == 42


def test_merge_devices_usage_ignores_an_unknown_uuid():
    devices = [_device("GPU-0")]

    merge_devices_usage(devices, [_usage("GPU-9")])

    assert devices[0].cores_utilization == 0
    assert devices[0].power_used is None


def test_merge_devices_usage_tolerates_nothing_to_merge():
    devices = [_device("GPU-0", appendix=None)]

    assert merge_devices_usage(devices, None) is devices
    assert merge_devices_usage(devices, []) is devices
    assert merge_devices_usage(None, [_usage("GPU-0")]) is None


# --------------------------------------------------------------------------- #
# The vendor detectors, as the expand step leaves them.                       #
# --------------------------------------------------------------------------- #


def test_every_detector_implements_the_split():
    for det in _DETECTORS:
        # No vendor overrides detect: its payload is detect_info's, plus a
        # usage merge that is a no-op until the vendor migrates. That is what
        # keeps detect()'s output identical to the pre-split one.
        assert type(det).detect is Detector.detect, det.name
        assert type(det).detect_info is not Detector.detect_info, det.name


def test_every_detector_accepts_no_usage():
    for det in _DETECTORS:
        devices = det.detect(usage=False)
        assert devices is None or isinstance(devices, list), det.name


# --------------------------------------------------------------------------- #
# get_pci_device_name: the pci.ids lookup mirroring the operator's            #
# --------------------------------------------------------------------------- #
# GetPCIDeviceNames / GetName.                                                #
# --------------------------------------------------------------------------- #

# An extract of the real pci.ids, keeping its exact shape: a class section, a
# comment, vendor lines at column 0, device lines behind one tab, subsystem
# lines behind two.
_PCI_IDS = """\
#\tList of PCI ID's
#
1002  Advanced Micro Devices, Inc. [AMD/ATI]
\t744c  Navi 31 [Radeon RX 7900 XT/7900 XTX/7900M]
\t\t1002 0e0d  Radeon RX 7900 XTX
\t\t1eae 7900  RX 7900 XTX Phantom Gaming
\t74a1  Aqua Vanjaram [Instinct MI300X]
1d94  Chengdu Haiguang IC Design Co., Ltd.
\t6210  Kunpeng [K100 AI]
\t\t1d94 6210  K100_AI
10de  NVIDIA Corporation
\t2330  GH100 [H100 SXM5 80GB]
C 03  Display controller
\t00  VGA compatible controller
"""


@pytest.fixture
def pci_ids(tmp_path, monkeypatch):
    """
    Point the pci.ids lookup at a fixture database.
    """

    def _write(content: str | None = _PCI_IDS) -> None:
        paths: tuple[str, ...] = ()
        if content is not None:
            path = tmp_path / "pci.ids"
            path.write_text(content, encoding="utf-8")
            paths = (str(path),)
        monkeypatch.setattr(
            "gpustack_runtime.detector.__utils__._PCI_IDS_PATHS",
            paths,
        )
        _load_pci_device_names.cache_clear()

    yield _write

    _load_pci_device_names.cache_clear()


def test_get_pci_device_name_resolves_a_vendor_device_pair(pci_ids):
    pci_ids()

    assert get_pci_device_name("1002", "74a1") == "Aqua Vanjaram [Instinct MI300X]"
    assert get_pci_device_name("1d94", "6210") == "Kunpeng [K100 AI]"
    assert get_pci_device_name("10de", "2330") == "GH100 [H100 SXM5 80GB]"


def test_get_pci_device_name_normalizes_the_ids(pci_ids):
    pci_ids()

    # sysfs hands out "0x1002", the SMI libraries hand out an int, and pci.ids
    # is lowercase hexadecimal.
    for vendor, device in (
        ("0x1002", "0x74A1"),
        ("1002", "74A1"),
        (0x1002, 0x74A1),
    ):
        assert get_pci_device_name(vendor, device) == "Aqua Vanjaram [Instinct MI300X]"


def test_get_pci_device_name_prefers_the_subsystem_name(pci_ids):
    pci_ids()

    assert (
        get_pci_device_name("1002", "744c", "1eae", "7900")
        == "RX 7900 XTX Phantom Gaming"
    )
    # An unknown subsystem falls back to the device name, as the operator's
    # GetName does.
    assert (
        get_pci_device_name("1002", "744c", "1eae", "0000")
        == "Navi 31 [Radeon RX 7900 XT/7900 XTX/7900M]"
    )
    assert (
        get_pci_device_name("1002", "744c")
        == "Navi 31 [Radeon RX 7900 XT/7900 XTX/7900M]"
    )


def test_get_pci_device_name_returns_nothing_when_unknown(pci_ids):
    pci_ids()

    assert get_pci_device_name("1002", "ffff") == ""
    assert get_pci_device_name("ffff", "744c") == ""
    assert get_pci_device_name("", "") == ""
    # The device class table trailing the vendors closes the vendor section:
    # its entries must not be attributed to the last vendor parsed.
    assert get_pci_device_name("10de", "00") == ""


def test_get_pci_device_name_tolerates_a_missing_database(pci_ids):
    pci_ids(content=None)

    assert get_pci_device_name("1002", "74a1") == ""


# --------------------------------------------------------------------------- #
# Topology model: independent appendices, serialization, and normalization.   #
# --------------------------------------------------------------------------- #


def test_topology_appendices_and_stringify_rows_are_independent():
    topo = Topology(ManufacturerEnum.NVIDIA, 4)

    assert len(topo.appendices) == 4
    topo.appendices[0]["links_count"] = 18
    assert topo.appendices[1] == {}
    assert topo.appendices[2] == {}
    assert topo.appendices[3] == {}

    rows = topo.stringify()
    assert len(rows) == 4
    rows[0].append("sentinel")
    assert "sentinel" not in rows[1]


def test_topology_to_dict_and_from_dict_round_trip():
    topo = Topology(manufacturer=ManufacturerEnum.NVIDIA, devices_count=2)
    topo.devices_distances = [
        [TopologyDistanceEnum.SELF, TopologyDistanceEnum.LINK],
        [TopologyDistanceEnum.LINK, TopologyDistanceEnum.SELF],
    ]
    topo.devices_cpu_affinities = ["0-31", "0-31"]
    topo.devices_numa_affinities = ["0", "0"]
    topo.appendices[0] = {
        "index": 0,
        "bdf": "0000:10:00.0",
        "uuid": "GPU-0",
        "links_count": 18,
        "links_state": (1 << 18) - 1,
        "links_active_count": 18,
    }
    topo.appendices[1] = {
        "index": 1,
        "bdf": "0000:11:00.0",
        "uuid": "GPU-1",
        "links_count": 18,
        "links_state": (1 << 12) - 1,
        "links_active_count": 12,
    }

    payload = topo.to_dict()
    assert set(payload.keys()) == {
        "manufacturer",
        "devices_distances",
        "devices_cpu_affinities",
        "devices_numa_affinities",
        "appendices",
    }

    restored = Topology.from_dict(json.loads(json.dumps(payload)))
    assert restored == topo
    assert restored.appendices[0] is not restored.appendices[1]


def test_topology_from_dict_loads_legacy_sample_shape():
    legacy = {
        "manufacturer": "nvidia",
        "devices_distances": [[0, 5], [5, 0]],
        "devices_cpu_affinities": ["0-51", "0-51"],
        "devices_numa_affinities": ["0", "0"],
        "appendices": [
            {"links_count": 18, "links_state": 262143, "links_active_count": 18},
            {"links_count": 18, "links_state": 262143, "links_active_count": 18},
        ],
    }

    topo = Topology.from_dict(legacy)
    assert topo.manufacturer == ManufacturerEnum.NVIDIA
    assert topo.to_dict() == legacy

    structured = topo.to_structured_dict()
    assert structured["manufacturer"] == "nvidia"
    assert structured["labels"] == [["SELF", "NV18"], ["NV18", "SELF"]]
    assert structured["tiers"] == [["self", "fast"], ["fast", "self"]]
    assert structured["cross_cpu_pairs"] == []
    assert structured["degraded_pairs"] == []


@pytest.mark.parametrize(
    "distance, expected",
    [
        (0, "self"),
        (5, "fast"),
        (10, "switch"),
        (20, "switch"),
        (30, "host"),
        (40, "cross_cpu"),
        (50, "cross_cpu"),
        (100, "unknown"),
        (999, "unknown"),
    ],
)
def test_distance_to_topology_tier(distance, expected):
    tier = distance_to_topology_tier(distance)
    assert isinstance(tier, TopologyTierEnum)
    assert tier.value == expected


def test_normalize_topology_exposes_structured_fields_and_vendor_labels():
    topo = Topology(ManufacturerEnum.NVIDIA, 4)
    topo.devices_distances = [
        [
            TopologyDistanceEnum.SELF,
            TopologyDistanceEnum.LINK,
            TopologyDistanceEnum.PHB,
            TopologyDistanceEnum.SYS,
        ],
        [
            TopologyDistanceEnum.LINK,
            TopologyDistanceEnum.SELF,
            TopologyDistanceEnum.PIX,
            TopologyDistanceEnum.NODE,
        ],
        [
            TopologyDistanceEnum.PHB,
            TopologyDistanceEnum.PIX,
            TopologyDistanceEnum.SELF,
            TopologyDistanceEnum.UNK,
        ],
        [
            TopologyDistanceEnum.SYS,
            TopologyDistanceEnum.NODE,
            TopologyDistanceEnum.UNK,
            TopologyDistanceEnum.SELF,
        ],
    ]
    topo.devices_cpu_affinities = ["0-15", "0-15", "0-15", "16-31"]
    topo.devices_numa_affinities = ["0", "0", "0", "1"]
    topo.appendices[0] = {
        "index": 0,
        "bdf": "0000:10:00.0",
        "uuid": "GPU-0",
        "name": "NVIDIA H100",
        "links_count": 4,
        "links_active_count": 4,
        "peer_link_counts": {"1": 4},
    }
    topo.appendices[1] = {
        "index": 1,
        "bdf": "0000:11:00.0",
        "uuid": "GPU-1",
        "name": "NVIDIA H100",
        "links_count": 4,
        "links_active_count": 3,
        "peer_link_counts": {"0": 3},
    }
    topo.appendices[2] = {
        "index": 2,
        "bdf": "0000:12:00.0",
        "uuid": "MIG-2",
        "parent_uuid": "GPU-PARENT",
        "name": "1g.10gb",
    }
    topo.appendices[3] = {
        "index": 3,
        "bdf": "0000:80:00.0",
        "uuid": "GPU-3",
    }

    structured = normalize_topology(topo)
    assert structured == topo.to_structured_dict()
    assert structured["manufacturer"] == "nvidia"
    assert structured["distances"] == topo.devices_distances
    assert structured["tiers"] == [
        ["self", "fast", "host", "cross_cpu"],
        ["fast", "self", "switch", "cross_cpu"],
        ["host", "switch", "self", "unknown"],
        ["cross_cpu", "cross_cpu", "unknown", "self"],
    ]
    assert structured["labels"] == [
        ["SELF", "NV3", "PHB", "SYS"],
        ["NV3", "SELF", "PIX", "NODE"],
        ["PHB", "PIX", "SELF", "UNK"],
        ["SYS", "NODE", "UNK", "SELF"],
    ]
    assert structured["cross_cpu_pairs"] == [[0, 3], [1, 3]]
    assert structured["degraded_pairs"] == [[0, 1]]

    dev0, dev1, dev2, dev3 = structured["devices"]
    assert dev0 == {
        "index": 0,
        "bdf": "0000:10:00.0",
        "uuid": "GPU-0",
        "parent_uuid": None,
        "name": "NVIDIA H100",
        "cpu_affinity": "0-15",
        "numa_affinity": "0",
        "links_count": 4,
        "links_active_count": 4,
        "degraded": False,
    }
    assert dev1["degraded"] is True
    assert dev2["parent_uuid"] == "GPU-PARENT"
    assert dev2["links_count"] is None
    assert dev2["links_active_count"] is None
    assert dev2["degraded"] is False
    assert dev3["name"] is None


@pytest.mark.parametrize(
    "manufacturer, expected_label",
    [
        (ManufacturerEnum.NVIDIA, "NVLink"),
        (ManufacturerEnum.AMD, "XGMI"),
        (ManufacturerEnum.ASCEND, "HCCS"),
        (ManufacturerEnum.HYGON, "XGMI"),
        (ManufacturerEnum.METAX, "MetaXLink"),
        (ManufacturerEnum.MTHREADS, "MTLink"),
        (ManufacturerEnum.THEAD, "ICNLink"),
    ],
)
def test_normalize_topology_vendor_fast_link_labels(manufacturer, expected_label):
    topo = Topology(manufacturer, 2)
    topo.devices_distances = [
        [TopologyDistanceEnum.SELF, TopologyDistanceEnum.LINK],
        [TopologyDistanceEnum.LINK, TopologyDistanceEnum.SELF],
    ]

    structured = normalize_topology(topo)
    assert structured["labels"] == [
        ["SELF", expected_label],
        [expected_label, "SELF"],
    ]


def test_mthreads_topology_requires_both_endpoints_active(monkeypatch):
    class _MTMLError(Exception):
        pass

    class _FakeMTML:
        MTMLError = _MTMLError
        MTML_TOPOLOGY_INTERNAL = 0
        MTML_TOPOLOGY_SINGLE = 1
        MTML_TOPOLOGY_MULTIPLE = 2
        MTML_TOPOLOGY_HOSTBRIDGE = 3
        MTML_TOPOLOGY_NODE = 4
        MTML_TOPOLOGY_SYSTEM = 5
        MTML_MTLINK_STATE_UP = 1
        MTML_MTLINK_STATE_DOWN = 0

        def __init__(self):
            self.freed: list[int] = []

        def mtmlLibraryInit(self):  # noqa: N802
            pass

        def mtmlLibraryInitDeviceByIndex(self, index):  # noqa: N802
            return index

        def mtmlLibraryFreeDevice(self, handle):  # noqa: N802
            self.freed.append(handle)

        def mtmlDeviceGetMtLinkSpec(self, handle):  # noqa: N802
            return SimpleNamespace(linkNum=4)

        def mtmlDeviceGetMtLinkState(self, handle, link_idx):  # noqa: N802
            # Device 0 and 1 have 4/4 links UP; device 2 has 0/4 links UP.
            if handle == 2:
                return self.MTML_MTLINK_STATE_DOWN
            return self.MTML_MTLINK_STATE_UP

        def mtmlDeviceGetTopologyLevel(self, h1, h2):  # noqa: N802
            return self.MTML_TOPOLOGY_HOSTBRIDGE

    fake = _FakeMTML()
    monkeypatch.setattr(mthreads, "pymtml", fake)
    monkeypatch.setattr(mthreads, "map_numa_node_to_cpu_affinity", lambda n: f"cpu-{n}")

    devices = [
        Device(
            manufacturer=ManufacturerEnum.MTHREADS,
            index=i,
            name="MTT S4000",
            uuid=f"MT-{i}",
            appendix={"bdf": f"0000:1{i}:00.0", "numa": "0"},
        )
        for i in range(3)
    ]

    topo = MThreadsDetector().get_topology(devices)
    assert topo is not None
    assert topo.devices_distances[0][1] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[1][0] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.PHB
    assert topo.devices_distances[2][0] == TopologyDistanceEnum.PHB
    assert topo.devices_distances[1][2] == TopologyDistanceEnum.PHB
    assert topo.devices_distances[2][1] == TopologyDistanceEnum.PHB
    assert topo.appendices[0]["links_active_count"] == 4
    assert topo.appendices[2]["links_active_count"] == 0
    assert topo.appendices[2]["degraded"] is True
    assert topo.appendices[0]["degraded"] is False
    assert sorted(fake.freed) == [0, 1, 2]

    structured = topo.to_structured_dict()
    assert structured["labels"][0][1] == "MTLink"
    assert structured["labels"][0][2] == "PHB"
    assert structured["degraded_pairs"] == [[0, 2], [1, 2]]


def test_thead_topology_requires_both_endpoints_active(monkeypatch):
    class _HGMLError(Exception):
        pass

    class _FakeHGML:
        HGMLError = _HGMLError
        HGML_SUCCESS = 0
        HGML_VALUE_TYPE_DOUBLE = 0
        HGML_VALUE_TYPE_UNSIGNED_INT = 1
        HGML_VALUE_TYPE_UNSIGNED_LONG = 2
        HGML_VALUE_TYPE_UNSIGNED_LONG_LONG = 3
        HGML_VALUE_TYPE_SIGNED_LONG_LONG = 4
        HGML_VALUE_TYPE_SIGNED_INT = 5
        HGML_FI_DEV_ICNLINK_LINK_COUNT = 91

        def hgmlInit(self):  # noqa: N802
            pass

        def hgmlDeviceGetHandleByUUID(self, uuid):  # noqa: N802
            return uuid

        def hgmlDeviceGetHandleByPciBusId(self, bdf):  # noqa: N802
            return bdf

        def hgmlDeviceGetFieldValues(self, handle, fieldIds):  # noqa: N802, N803
            return [
                SimpleNamespace(
                    hgmlReturn=self.HGML_SUCCESS,
                    valueType=self.HGML_VALUE_TYPE_UNSIGNED_INT,
                    value=SimpleNamespace(uiVal=7),
                ),
            ]

        def hgmlDeviceGetIcnLinkState(self, handle, link_idx):  # noqa: N802
            # PPU-0 and PPU-1 have 7/7 active; PPU-2 has 0/7 active.
            return 0 if handle == "PPU-2" else 1

        def hgmlDeviceGetTopologyCommonAncestor(self, h1, h2):  # noqa: N802
            return TopologyDistanceEnum.SYS

    monkeypatch.setattr(thead, "pyhgml", _FakeHGML())
    monkeypatch.setattr(thead, "map_numa_node_to_cpu_affinity", lambda n: f"cpu-{n}")

    devices = [
        Device(
            manufacturer=ManufacturerEnum.THEAD,
            index=i,
            name="T-Head PPU",
            uuid=f"PPU-{i}",
            appendix={"bdf": f"0000:2{i}:00.0", "numa": str(i // 2)},
        )
        for i in range(3)
    ]

    topo = THeadDetector().get_topology(devices)
    assert topo is not None
    assert topo.devices_distances[0][1] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.SYS
    assert topo.devices_distances[1][2] == TopologyDistanceEnum.SYS
    assert topo.appendices[0]["links_active_count"] == 7
    assert topo.appendices[2]["links_active_count"] == 0
    assert topo.appendices[2]["degraded"] is True

    structured = topo.to_structured_dict()
    assert structured["labels"][0][1] == "ICNLink"
    assert structured["labels"][0][2] == "SYS"
    assert structured["cross_cpu_pairs"] == [[0, 2], [1, 2]]
    assert structured["degraded_pairs"] == [[0, 2], [1, 2]]


def test_normalize_topology_treats_unpopulated_off_diagonal_zeros_as_unknown():
    # Intel / Denglin / Ascend DCMI V2 leave off-diagonal entries at 0.
    unpopulated = Topology(ManufacturerEnum.INTEL, 4)
    unpopulated.devices_numa_affinities = ["0", "0", "1", "1"]
    unpopulated.appendices[0] = {"bdf": "0000:03:00.0"}
    unpopulated.appendices[1] = {"bdf": "0000:04:00.0"}
    unpopulated.appendices[2] = {"bdf": "0000:83:00.0"}
    unpopulated.appendices[3] = {"bdf": "0000:84:00.0"}

    structured = normalize_topology(unpopulated)
    for i in range(4):
        for j in range(4):
            if i == j:
                assert structured["tiers"][i][j] == "self"
                assert structured["labels"][i][j] == "SELF"
            else:
                assert structured["tiers"][i][j] == "unknown"
                assert structured["labels"][i][j] == "UNK"

    # Legacy all-zero matrix with empty appendices also normalizes off-diagonal to unknown.
    legacy_zero = Topology(ManufacturerEnum.DENGLIN, 3)
    legacy_zero.devices_numa_affinities = ["0", "0", "0"]
    legacy_structured = normalize_topology(legacy_zero)
    assert legacy_structured["tiers"] == [
        ["self", "unknown", "unknown"],
        ["unknown", "self", "unknown"],
        ["unknown", "unknown", "self"],
    ]
    assert legacy_structured["labels"] == [
        ["SELF", "UNK", "UNK"],
        ["UNK", "SELF", "UNK"],
        ["UNK", "UNK", "SELF"],
    ]

    # Two MIG slices on the same physical card in a 2x2 all-zero matrix stay SELF.
    same_card_mig = Topology(ManufacturerEnum.NVIDIA, 2)
    same_card_mig.appendices[0] = {
        "bdf": "0000:00:0a.0",
        "parent_uuid": "GPU-0",
    }
    same_card_mig.appendices[1] = {
        "bdf": "0000:00:0a.0",
        "parent_uuid": "GPU-0",
    }
    mig_structured = normalize_topology(same_card_mig)
    assert mig_structured["tiers"] == [["self", "self"], ["self", "self"]]
    assert mig_structured["labels"] == [["SELF", "SELF"], ["SELF", "SELF"]]

    # Legacy populated MIG matrix (no bdf/parent_uuid) keeps off-diagonal 0 as SELF,
    # whereas distinct BDFs or differing NUMA nodes on off-diagonal 0 become unknown.
    populated = Topology(ManufacturerEnum.NVIDIA, 3)
    populated.devices_distances = [
        [0, 0, 5],
        [0, 0, 5],
        [5, 5, 0],
    ]
    populated.devices_numa_affinities = ["0", "0", "0"]
    pop_structured = normalize_topology(populated)
    assert pop_structured["tiers"][0][1] == "self"
    assert pop_structured["labels"][0][1] == "SELF"

    populated.appendices[0] = {"bdf": "0000:00:0a.0"}
    populated.appendices[1] = {"bdf": "0000:00:0b.0"}
    populated.appendices[2] = {"bdf": "0000:00:0c.0"}
    mismatch_structured = normalize_topology(populated)
    assert mismatch_structured["tiers"][0][1] == "unknown"
    assert mismatch_structured["labels"][0][1] == "UNK"


def test_get_devices_topologies_backfills_physical_identities_across_vendors(
    monkeypatch,
):
    class _StubDetector(Detector):
        def __init__(self, manu: ManufacturerEnum):
            super().__init__(manu)

        @staticmethod
        def is_supported() -> bool:
            return True

        def detect_info(self) -> Devices | None:
            return []

        def detect_usage(self, devices: Devices | None = None) -> Devices | None:
            return devices

        def get_topology(self, devices: Devices | None = None) -> Topology | None:
            return Topology(self.manufacturer, len(devices or []))

    intel_det = _StubDetector(ManufacturerEnum.INTEL)
    ascend_det = _StubDetector(ManufacturerEnum.ASCEND)
    hygon_det = _StubDetector(ManufacturerEnum.HYGON)
    monkeypatch.setitem(_DETECTORS_MAP, ManufacturerEnum.INTEL, intel_det)
    monkeypatch.setitem(_DETECTORS_MAP, ManufacturerEnum.ASCEND, ascend_det)
    monkeypatch.setitem(_DETECTORS_MAP, ManufacturerEnum.HYGON, hygon_det)

    intel_devs = [
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=2,
            name="Intel Arc Pro B60",
            uuid="INTEL-2",
            appendix={"pci_bdf": "0000:03:00.0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=3,
            name="Intel Arc Pro B60",
            uuid="INTEL-3",
            appendix={"pci_bdf": None},
        ),
    ]
    topos = get_devices_topologies(devices=intel_devs)
    assert len(topos) == 1
    structured = topos[0].to_structured_dict()
    assert structured["devices"][0]["index"] == 2
    assert structured["devices"][0]["bdf"] == "0000:03:00.0"
    assert structured["devices"][0]["uuid"] == "INTEL-2"
    assert structured["devices"][0]["name"] == "Intel Arc Pro B60"
    assert structured["devices"][1]["index"] == 3
    assert structured["devices"][1]["bdf"] is None

    hygon_devs = [
        Device(
            manufacturer=ManufacturerEnum.HYGON,
            index=8,
            name="1g.16gb",
            uuid="MIG-HYGON-0",
            appendix={
                "bdf": "0000:0B:00.0",
                "sliced": True,
                "parent_uuid": "GPU-HYGON-0",
            },
        ),
    ]
    hygon_topos = get_devices_topologies(devices=hygon_devs)
    h_dev = hygon_topos[0].to_structured_dict()["devices"][0]
    assert h_dev["index"] == 8
    assert h_dev["bdf"] == "0000:0b:00.0"
    assert h_dev["uuid"] == "MIG-HYGON-0"
    assert h_dev["parent_uuid"] == "GPU-HYGON-0"
    assert h_dev["name"] == "1g.16gb"

    ascend_devs = [
        Device(
            manufacturer=ManufacturerEnum.ASCEND,
            index=4,
            name="Ascend 910B2",
            uuid="NPU-4",
            appendix={"bdf": "0000:C1:00.0"},
        ),
    ]
    ascend_topos = get_devices_topologies(devices=ascend_devs)
    a_dev = ascend_topos[0].to_structured_dict()["devices"][0]
    assert a_dev["index"] == 4
    assert a_dev["bdf"] == "0000:c1:00.0"
    assert a_dev["uuid"] == "NPU-4"


def test_mthreads_topology_pair_bridged_null_bdf_and_error_resilience(monkeypatch):
    class _MTMLError(Exception):
        pass

    class _FakeMTML:
        MTMLError = _MTMLError
        MTML_TOPOLOGY_INTERNAL = 0
        MTML_TOPOLOGY_SINGLE = 1
        MTML_TOPOLOGY_MULTIPLE = 2
        MTML_TOPOLOGY_HOSTBRIDGE = 3
        MTML_TOPOLOGY_NODE = 4
        MTML_TOPOLOGY_SYSTEM = 5
        MTML_MTLINK_STATE_DOWN = 0
        MTML_MTLINK_STATE_UP = 1

        def __init__(
            self,
            *,
            remote_device_supported: bool = True,
            layouts_supported: bool = True,
            lane_errors: dict[tuple[int, int], bool] | None = None,
            free_error_on: int | None = None,
        ):
            self.remote_device_supported = remote_device_supported
            self.layouts_supported = layouts_supported
            self.lane_errors = lane_errors or {}
            self.free_error_on = free_error_on
            self.freed: list[int] = []
            # Pair-bridged: 0<->1 on NUMA 0, 2<->3 on NUMA 1.
            self.peers = {0: 1, 1: 0, 2: 3, 3: 2}
            self.bdfs = {
                0: (0x0000, 0x10, 0x00),
                1: (0x0000, 0x11, 0x00),
                2: (0x0000, 0x80, 0x00),
                3: (0x0000, 0x81, 0x00),
            }

        def mtmlLibraryInit(self):  # noqa: N802
            pass

        def mtmlLibraryInitDeviceByIndex(self, index):  # noqa: N802
            return index

        def mtmlLibraryFreeDevice(self, handle):  # noqa: N802
            self.freed.append(handle)
            if self.free_error_on == handle:
                msg = "free failed"
                raise _MTMLError(msg)

        def mtmlDeviceGetUUID(self, handle):  # noqa: N802
            return f"MT-{handle}"

        def mtmlDeviceGetPciInfo(self, handle):  # noqa: N802
            seg, bus, dev = self.bdfs[handle]
            return SimpleNamespace(segment=seg, bus=bus, device=dev)

        def mtmlDeviceGetMtLinkSpec(self, handle):  # noqa: N802
            return SimpleNamespace(linkNum=4)

        def mtmlDeviceGetMtLinkState(self, handle, link_idx):  # noqa: N802
            if self.lane_errors.get((handle, link_idx)):
                msg = "lane error"
                raise _MTMLError(msg)
            return self.MTML_MTLINK_STATE_UP

        def mtmlDeviceGetMtLinkRemoteDevice(self, handle, link_idx):  # noqa: N802
            if not self.remote_device_supported:
                msg = "remote device unsupported"
                raise _MTMLError(msg)
            return self.peers[handle]

        def mtmlDeviceCountMtLinkLayouts(self, h1, h2):  # noqa: N802
            if not self.layouts_supported:
                msg = "layouts unsupported"
                raise _MTMLError(msg)
            return 4 if self.peers.get(h1) == h2 else 0

        def mtmlDeviceGetTopologyLevel(self, h1, h2):  # noqa: N802
            return (
                self.MTML_TOPOLOGY_HOSTBRIDGE
                if (h1 // 2) == (h2 // 2)
                else self.MTML_TOPOLOGY_SYSTEM
            )

    monkeypatch.setattr(mthreads, "map_numa_node_to_cpu_affinity", lambda n: f"cpu-{n}")
    devices = [
        Device(
            manufacturer=ManufacturerEnum.MTHREADS,
            index=i,
            name="MTT S4000",
            uuid=f"MT-{i}",
            appendix={
                "bdf": f"0000:{0x10 + i:02x}:00.0"
                if i < 2
                else f"0000:{0x80 + (i - 2):02x}:00.0",
                "numa": str(i // 2),
            },
        )
        for i in range(4)
    ]

    # 1. Pair-bridged via mtmlDeviceGetMtLinkRemoteDevice preserves SYS across sockets.
    fake = _FakeMTML(free_error_on=0)
    monkeypatch.setattr(mthreads, "pymtml", fake)
    topo = MThreadsDetector().get_topology(devices)
    assert topo is not None
    assert topo.devices_distances[0][1] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[2][3] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.SYS
    assert topo.devices_distances[1][3] == TopologyDistanceEnum.SYS
    # Free error on handle 0 must not prevent freeing handles 1..3.
    assert sorted(fake.freed) == [0, 1, 2, 3]
    structured = topo.to_structured_dict()
    assert structured["cross_cpu_pairs"] == [[0, 2], [0, 3], [1, 2], [1, 3]]

    # 2. Pair-bridged via mtmlDeviceCountMtLinkLayouts when remote-device is unsupported.
    fake_layouts = _FakeMTML(remote_device_supported=False, layouts_supported=True)
    monkeypatch.setattr(mthreads, "pymtml", fake_layouts)
    topo_layouts = MThreadsDetector().get_topology(devices)
    assert topo_layouts is not None
    assert topo_layouts.devices_distances[0][1] == TopologyDistanceEnum.LINK
    assert topo_layouts.devices_distances[2][3] == TopologyDistanceEnum.LINK
    assert topo_layouts.devices_distances[0][2] == TopologyDistanceEnum.SYS

    # 3. Single-lane error continues remaining lanes; total-lane error omits link state.
    lane_errors = {
        (0, 1): True,
        (2, 0): True,
        (2, 1): True,
        (2, 2): True,
        (2, 3): True,
    }
    fake_err = _FakeMTML(lane_errors=lane_errors)
    monkeypatch.setattr(mthreads, "pymtml", fake_err)
    topo_err = MThreadsDetector().get_topology(devices)
    assert topo_err is not None
    # GPU 0 lost lane 1 only -> 3/4 active, degraded=True.
    assert topo_err.appendices[0]["links_active_count"] == 3
    assert topo_err.appendices[0]["degraded"] is True
    # GPU 2 failed every lane -> link state omitted (not falsely degraded=True).
    assert "links_count" not in topo_err.appendices[2]
    assert topo_err.to_structured_dict()["devices"][2]["degraded"] is False
    assert topo_err.devices_distances[2][3] == TopologyDistanceEnum.PHB

    # 4. bdf=None must never become "none" or collide as SELF.
    null_bdf_devs = [
        Device(
            manufacturer=ManufacturerEnum.MTHREADS,
            index=0,
            uuid="MT-0",
            appendix={"bdf": None, "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.MTHREADS,
            index=2,
            uuid="MT-2",
            appendix={"bdf": None, "numa": "1"},
        ),
    ]
    fake_null = _FakeMTML(remote_device_supported=False, layouts_supported=True)
    monkeypatch.setattr(mthreads, "pymtml", fake_null)
    topo_null = MThreadsDetector().get_topology(null_bdf_devs)
    assert topo_null is not None
    assert topo_null.devices_distances[0][1] == TopologyDistanceEnum.SYS
    assert topo_null.appendices[0].get("bdf") is None
    assert topo_null.appendices[1].get("bdf") is None


def test_thead_topology_pair_bridged_null_bdf_and_error_resilience(monkeypatch):
    class _HGMLError(Exception):
        pass

    class _FakeHGML:
        HGMLError = _HGMLError
        HGML_SUCCESS = 0
        HGML_VALUE_TYPE_DOUBLE = 0
        HGML_VALUE_TYPE_UNSIGNED_INT = 1
        HGML_VALUE_TYPE_UNSIGNED_LONG = 2
        HGML_VALUE_TYPE_UNSIGNED_LONG_LONG = 3
        HGML_VALUE_TYPE_SIGNED_LONG_LONG = 4
        HGML_VALUE_TYPE_SIGNED_INT = 5
        HGML_FI_DEV_ICNLINK_LINK_COUNT = 91
        HGML_ICNLINK_DEVICE_TYPE_PPU = 0x00
        HGML_ICNLINK_DEVICE_TYPE_SWITCH = 0x02
        HGML_ICNLINK_DEVICE_TYPE_UNKNOWN = 0xFF

        def __init__(self, *, lane_errors: dict[tuple[str, int], bool] | None = None):
            self.lane_errors = lane_errors or {}
            self.peers = {
                "PPU-0": "0000:21:00.0",
                "PPU-1": "0000:20:00.0",
                "PPU-2": "0000:81:00.0",
                "PPU-3": "0000:80:00.0",
            }
            self.link_queries: list[str] = []

        def hgmlInit(self):  # noqa: N802
            pass

        def hgmlDeviceGetHandleByUUID(self, uuid):  # noqa: N802
            return uuid

        def hgmlDeviceGetHandleByPciBusId(self, bdf):  # noqa: N802
            return bdf

        def hgmlDeviceGetFieldValues(self, handle, fieldIds):  # noqa: N802, N803
            self.link_queries.append(handle)
            return [
                SimpleNamespace(
                    hgmlReturn=self.HGML_SUCCESS,
                    valueType=self.HGML_VALUE_TYPE_UNSIGNED_INT,
                    value=SimpleNamespace(uiVal=7),
                ),
            ]

        def hgmlDeviceGetIcnLinkState(self, handle, link_idx):  # noqa: N802
            if self.lane_errors.get((handle, link_idx)):
                msg = "lane error"
                raise _HGMLError(msg)
            return 1

        def hgmlDeviceGetIcnLinkRemoteDeviceType(self, handle, link_idx):  # noqa: N802
            return self.HGML_ICNLINK_DEVICE_TYPE_PPU

        def hgmlDeviceGetIcnLinkRemotePciInfo(self, handle, link_idx):  # noqa: N802
            bdf = self.peers[handle]
            return SimpleNamespace(busId=f"0000{bdf}", busIdLegacy=bdf)

        def hgmlDeviceGetTopologyCommonAncestor(self, h1, h2):  # noqa: N802
            return TopologyDistanceEnum.SYS

    monkeypatch.setattr(thead, "map_numa_node_to_cpu_affinity", lambda n: f"cpu-{n}")
    bdfs = ["0000:20:00.0", "0000:21:00.0", "0000:80:00.0", "0000:81:00.0"]
    devices = [
        Device(
            manufacturer=ManufacturerEnum.THEAD,
            index=i,
            name="T-Head PPU",
            uuid=f"PPU-{i}",
            appendix={"bdf": bdfs[i], "numa": str(i // 2)},
        )
        for i in range(4)
    ]

    # 1. Pair-bridged 0<->1, 2<->3 preserves SYS across unbridged pairs.
    fake = _FakeHGML()
    monkeypatch.setattr(thead, "pyhgml", fake)
    topo = THeadDetector().get_topology(devices)
    assert topo is not None
    assert topo.devices_distances[0][1] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[2][3] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.SYS
    assert topo.devices_distances[1][3] == TopologyDistanceEnum.SYS
    assert topo.to_structured_dict()["cross_cpu_pairs"] == [
        [0, 2],
        [0, 3],
        [1, 2],
        [1, 3],
    ]

    # 2. Per-lane error keeps remaining lanes; total-lane error omits link state.
    lane_errors = {("PPU-0", 1): True}
    for lane in range(7):
        lane_errors[("PPU-2", lane)] = True
    monkeypatch.setattr(thead, "pyhgml", _FakeHGML(lane_errors=lane_errors))
    topo_err = THeadDetector().get_topology(devices)
    assert topo_err is not None
    assert topo_err.appendices[0]["links_active_count"] == 6
    assert topo_err.appendices[0]["degraded"] is True
    assert "links_count" not in topo_err.appendices[2]
    assert topo_err.to_structured_dict()["devices"][2]["degraded"] is False
    assert topo_err.devices_distances[2][3] == TopologyDistanceEnum.SYS

    # 3. bdf=None must never become "none", collide as SELF, or share link cache.
    fake_null = _FakeHGML()
    monkeypatch.setattr(thead, "pyhgml", fake_null)
    null_devs = [
        Device(
            manufacturer=ManufacturerEnum.THEAD,
            index=0,
            uuid="PPU-0",
            appendix={"bdf": None, "numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.THEAD,
            index=2,
            uuid="PPU-2",
            appendix={"bdf": None, "numa": "1"},
        ),
    ]
    topo_null = THeadDetector().get_topology(null_devs)
    assert topo_null is not None
    assert topo_null.devices_distances[0][1] == TopologyDistanceEnum.SYS
    assert topo_null.appendices[0].get("bdf") is None
    assert topo_null.appendices[1].get("bdf") is None
    assert fake_null.link_queries == ["PPU-0", "PPU-2"]


def test_normalize_topology_degraded_pairs_distinguishes_p2p_from_nvswitch_loss():
    # Pair-bridged 4-GPU host (0<->1 degraded 3/4, 2<->3 healthy 4/4, SYS across sockets):
    # only the degraded bridge [0, 1] is in degraded_pairs, not unrelated SYS pairs.
    p2p = Topology(
        manufacturer=ManufacturerEnum.NVIDIA,
        devices_count=4,
        devices_distances=[
            [0, 5, 50, 50],
            [5, 0, 50, 50],
            [50, 50, 0, 5],
            [50, 50, 5, 0],
        ],
        appendices=[
            {"links_count": 4, "links_active_count": 3, "peer_link_counts": {"1": 3}},
            {"links_count": 4, "links_active_count": 3, "peer_link_counts": {"0": 3}},
            {"links_count": 4, "links_active_count": 4, "peer_link_counts": {"3": 4}},
            {"links_count": 4, "links_active_count": 4, "peer_link_counts": {"2": 4}},
        ],
    )
    assert normalize_topology(p2p)["degraded_pairs"] == [[0, 1]]

    # 4-GPU NVSwitch host where GPU 1 lost all 18/18 links and fell back to PHB:
    # healthy peers have switch links to multiple peers, so all 3 pairs touching GPU 1
    # remain flagged as degraded high-speed pairs.
    nvswitch = Topology(
        manufacturer=ManufacturerEnum.NVIDIA,
        devices_count=4,
        devices_distances=[
            [0, 30, 5, 5],
            [30, 0, 30, 30],
            [5, 30, 0, 5],
            [5, 30, 5, 0],
        ],
        appendices=[
            {
                "links_count": 18,
                "links_active_count": 18,
                "peer_link_counts": {"2": 18, "3": 18},
            },
            {"links_count": 18, "links_active_count": 0},
            {
                "links_count": 18,
                "links_active_count": 18,
                "peer_link_counts": {"0": 18, "3": 18},
            },
            {
                "links_count": 18,
                "links_active_count": 18,
                "peer_link_counts": {"0": 18, "2": 18},
            },
        ],
    )
    assert normalize_topology(nvswitch)["degraded_pairs"] == [[0, 1], [1, 2], [1, 3]]


def test_normalize_topology_sparse_vendor_indices_use_matrix_positions():
    # Vendor indices [0, 2, 5] have gaps, while matrix positions are [0, 1, 2].
    topo = Topology(
        manufacturer=ManufacturerEnum.NVIDIA,
        devices_count=3,
        devices_distances=[
            [0, 5, 50],
            [5, 0, 50],
            [50, 50, 0],
        ],
        appendices=[
            {
                "index": 0,
                "bdf": "0000:10:00.0",
                "links_count": 4,
                "links_active_count": 3,
                "peer_link_counts": {"1": 3},
            },
            {
                "index": 2,
                "bdf": "0000:11:00.0",
                "links_count": 4,
                "links_active_count": 3,
                "peer_link_counts": {"0": 3},
            },
            {
                "index": 5,
                "bdf": "0000:80:00.0",
            },
        ],
    )
    structured = normalize_topology(topo)
    assert [d["index"] for d in structured["devices"]] == [0, 2, 5]
    assert structured["labels"] == [
        ["SELF", "NV3", "SYS"],
        ["NV3", "SELF", "SYS"],
        ["SYS", "SYS", "SELF"],
    ]
    assert structured["degraded_pairs"] == [[0, 1]]
    assert structured["cross_cpu_pairs"] == [[0, 2], [1, 2]]


def test_backfill_topology_identities_normalizes_domainless_bdf():
    from gpustack_runtime.detector import _backfill_topology_identities  # noqa: PLC0415

    topo = Topology(ManufacturerEnum.NVIDIA, 1)
    devs = [
        Device(
            manufacturer=ManufacturerEnum.NVIDIA,
            index=0,
            uuid="GPU-0",
            name="Test GPU",
            appendix={"bdf": "07:00.0"},
        ),
    ]
    _backfill_topology_identities(topo, devs)
    assert topo.appendices[0]["bdf"] == "0000:07:00.0"


# --------------------------------------------------------------------------- #
# Manufacturer / backend mappings and default environment variable mappings.  #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "manufacturer, backend",
    [
        (ManufacturerEnum.AMD, "rocm"),
        (ManufacturerEnum.ASCEND, "cann"),
        (ManufacturerEnum.BIREN, "supa"),
        (ManufacturerEnum.CAMBRICON, "neuware"),
        (ManufacturerEnum.DENGLIN, "dl"),
        (ManufacturerEnum.ENFLAME, "tops"),
        (ManufacturerEnum.HYGON, "dtk"),
        (ManufacturerEnum.ILUVATAR, "corex"),
        (ManufacturerEnum.INTEL, "oneapi"),
        (ManufacturerEnum.KUNLUNXIN, "xre"),
        (ManufacturerEnum.METAX, "maca"),
        (ManufacturerEnum.MTHREADS, "musa"),
        (ManufacturerEnum.NVIDIA, "cuda"),
        (ManufacturerEnum.THEAD, "hggc"),
    ],
)
def test_manufacturer_backend_bidirectional_mapping(manufacturer, backend):
    assert manufacturer_to_backend(manufacturer) == backend
    assert backend_to_manufacturer(backend) == manufacturer


def test_default_envs_mappings_include_biren_enflame_kunlunxin(monkeypatch):
    env_keys = (
        "GPUSTACK_RUNTIME_DETECT_BACKEND_MAP_RESOURCE_KEY",
        "GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_CDI",
        "GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_CLASS",
        "GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_DOCKER_RUNTIME",
        "GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES",
        "GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_BACKEND_VISIBLE_DEVICES",
        "GPUSTACK_RUNTIME_DEPLOY_BACKEND_VISIBLE_DEVICES_VALUE_ALIGNMENT",
        "GPUSTACK_RUNTIME_DETECT_PCI_CLASS_PREFIXES",
        "GPUSTACK_PCI_CLASS_PREFIXES",
    )
    for key in env_keys:
        monkeypatch.delenv(key, raising=False)
        if key.startswith("GPUSTACK_RUNTIME_"):
            monkeypatch.delenv(key.removeprefix("GPUSTACK_RUNTIME_"), raising=False)
    envs.__getattr__.cache_clear()

    try:
        backend_map = envs.GPUSTACK_RUNTIME_DETECT_BACKEND_MAP_RESOURCE_KEY
        assert backend_map["supa"] == "birentech.com/devices"
        assert backend_map["tops"] == "enflame.com/devices"
        assert backend_map["xre"] == "kunlunxin.com/devices"

        cdi_map = envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_CDI
        assert cdi_map["birentech.com/devices"] == "birentech.com/gpu"
        assert cdi_map["enflame.com/devices"] == "enflame.com/gcu"
        assert cdi_map["kunlunxin.com/devices"] == "kunlunxin.com/xpu"

        runtime_class_map = envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_CLASS
        assert runtime_class_map["enflame.com/gcu"] == "enflame"
        assert "kunlunxin.com/xpu" not in runtime_class_map
        assert "birentech.com/gpu" not in runtime_class_map

        docker_runtime_map = (
            envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_DOCKER_RUNTIME
        )
        assert docker_runtime_map["enflame.com/devices"] == "enflame"
        assert "kunlunxin.com/devices" not in docker_runtime_map
        assert "birentech.com/devices" not in docker_runtime_map

        runtime_visible_map = (
            envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES
        )
        assert runtime_visible_map["birentech.com/devices"] == "BR_PHY_CARDS"
        assert runtime_visible_map["enflame.com/devices"] == "ENFLAME_VISIBLE_DEVICES"
        assert runtime_visible_map["kunlunxin.com/devices"] == "XPU_VISIBLE_DEVICES"

        backend_visible_map = (
            envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_BACKEND_VISIBLE_DEVICES
        )
        assert backend_visible_map["birentech.com/devices"] == ["SUPA_VISIBLE_DEVICES"]
        assert backend_visible_map["enflame.com/devices"] == ["TOPS_VISIBLE_DEVICES"]
        assert backend_visible_map["kunlunxin.com/devices"] == ["XPU_VISIBLE_DEVICES"]

        alignment = envs.GPUSTACK_RUNTIME_DEPLOY_BACKEND_VISIBLE_DEVICES_VALUE_ALIGNMENT
        assert {
            "ASCEND_RT_VISIBLE_DEVICES",
            "NPU_VISIBLE_DEVICES",
            "XPU_VISIBLE_DEVICES",
            "SUPA_VISIBLE_DEVICES",
            "TOPS_VISIBLE_DEVICES",
        }.issubset(alignment)

        pci_prefixes = envs.GPUSTACK_RUNTIME_DETECT_PCI_CLASS_PREFIXES
        assert "0780" not in pci_prefixes
        assert "07" not in pci_prefixes
    finally:
        envs.__getattr__.cache_clear()
