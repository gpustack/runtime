from __future__ import annotations

import sys
from typing import ClassVar

import pytest

from gpustack_runtime.detector.__types__ import TopologyDistanceEnum
from gpustack_runtime.detector.__utils__ import (
    PCIDevice,
    clone_exception,
    compute_gpu_nic_distances,
    get_pci_device_distance,
    normalize_pci_bdf,
)


# --------------------------------------------------------------------------- #
# Exception classes that mimic the real binding error types, to exercise the   #
# constructor shapes clone_exception has to survive.                           #
# --------------------------------------------------------------------------- #
class RocmLikeError(Exception):
    """Custom __init__ that does NOT call super().__init__ (like ROCMSMIError)."""

    def __init__(self, value):
        self.value = value

    def __str__(self):
        return f"rocm {self.value}"


class DcmiLikeError(Exception):
    """Custom __new__(cls, value) that requires a positional arg (like DCMIError)."""

    _mapping: ClassVar[dict] = {}

    def __new__(cls, value):
        target = DcmiLikeError._mapping.get(value, cls)
        obj = Exception.__new__(target)
        obj.value = value
        return obj

    def __str__(self):
        return f"dcmi {self.value}"


class AmdSmiLikeError(Exception):
    """super().__init__() with no args -> args == (); state lives in __dict__.

    This is the case that `type(exc)(*exc.args)` CANNOT reconstruct.
    """

    def __init__(self, err_code):
        super().__init__()
        self.err_code = err_code
        self.err_info = f"info-{err_code}"

    def __str__(self):
        return f"Error code: {self.err_code} | {self.err_info}"


def _tb_len(exc: BaseException) -> int:
    n = 0
    tb = exc.__traceback__
    while tb:
        n += 1
        tb = tb.tb_next
    return n


ALL_CASES = [
    RocmLikeError(-99997),
    DcmiLikeError(-8007),
    AmdSmiLikeError(43),
    ValueError("boom"),
    RuntimeError("multi", "arg", 3),
]


# --------------------------------------------------------------------------- #
# Correctness: the clone must be usable in place of the original.              #
# --------------------------------------------------------------------------- #
def test_clone_preserves_type():
    for exc in ALL_CASES:
        clone = clone_exception(exc)
        assert type(clone) is type(exc)


def test_clone_is_a_distinct_object():
    for exc in ALL_CASES:
        clone = clone_exception(exc)
        assert clone is not exc


def test_clone_preserves_args_and_attributes_and_str():
    for exc in ALL_CASES:
        clone = clone_exception(exc)
        assert clone.args == exc.args
        assert clone.__dict__ == exc.__dict__
        # str() relies on the preserved state; it must render identically.
        assert str(clone) == str(exc)


def test_clone_still_matches_except_clause():
    # A caller doing `except RocmLikeError` must still catch the clone.
    with pytest.raises(RocmLikeError) as info:
        raise clone_exception(RocmLikeError(-1))
    assert info.value.value == -1


@pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="Exception.add_note() was added in Python 3.11",
)
def test_clone_preserves_notes():
    # __notes__ (add_note, 3.11+) lives in __dict__, so it is carried over by
    # the __dict__ copy without any special handling.
    exc = ValueError("boom")
    exc.add_note("first note")
    exc.add_note("second note")
    clone = clone_exception(exc)
    assert clone.__notes__ == ["first note", "second note"]


def test_clone_handles_amdsmi_style_empty_args():
    # The whole reason we don't use `type(exc)(*exc.args)`: it blows up here.
    exc = AmdSmiLikeError(7)
    assert exc.args == ()
    clone = clone_exception(exc)
    assert clone.err_code == 7
    assert clone.err_info == "info-7"


# --------------------------------------------------------------------------- #
# The point of the helper: cloning + re-raising must NOT grow the cached       #
# exception's traceback (this is the gpustack/gpustack#5342 regression).       #
# --------------------------------------------------------------------------- #
def test_reraising_clones_does_not_grow_cached_traceback():
    # Seed a traceback on the "cached" exception, like a first failed init.
    with pytest.raises(RocmLikeError) as info:
        raise RocmLikeError(-99997)
    cached = info.value

    baseline = _tb_len(cached)

    raised = []
    for _ in range(500):
        with pytest.raises(RocmLikeError) as info:
            raise clone_exception(cached) from None
        raised.append(info.value)

    # The cached object's traceback is untouched by the re-raises.
    assert _tb_len(cached) == baseline
    # Every raise produced a fresh object, never the cached one.
    assert all(r is not cached for r in raised)


def test_contrast_reraising_same_object_would_grow_traceback():
    # Demonstrates the bug the helper fixes: re-raising the SAME object grows
    # its traceback unbounded. (Sanity check that our test measures the right
    # thing; not testing clone_exception here.)
    with pytest.raises(RocmLikeError) as info:
        raise RocmLikeError(-99997)
    cached = info.value

    before = _tb_len(cached)
    for _ in range(50):
        with pytest.raises(RocmLikeError):
            raise cached
    assert _tb_len(cached) > before


def test_clone_severs_cause_and_context_when_raised_from_none():
    with pytest.raises(ValueError, match="x") as info:
        raise clone_exception(ValueError("x")) from None
    assert info.value.__cause__ is None
    assert info.value.__suppress_context__ is True


# --------------------------------------------------------------------------- #
# PCIe BDF normalization & GPU-to-NIC distance tests                           #
# --------------------------------------------------------------------------- #
def _create_sysfs_pci_device(
    sysfs_root,
    topo_rel_path: str,
    bdf: str,
    *,
    pci_class: str = "0x030200",
    vendor: str = "0x10de",
    numa_node: int | None = 0,
    include_config: bool = True,
) -> None:
    """Create a synthetic Linux sysfs PCI device tree entry and bus symlink."""
    real_dev = sysfs_root / "devices" / topo_rel_path / bdf
    real_dev.mkdir(parents=True, exist_ok=True)
    (real_dev / "class").write_text(f"{pci_class}\n", encoding="utf-8")
    (real_dev / "vendor").write_text(f"{vendor}\n", encoding="utf-8")
    if include_config:
        (real_dev / "config").write_bytes(b"\xde\x10\x30\x23" + b"\x00" * 60)
    if numa_node is not None:
        (real_dev / "numa_node").write_text(f"{numa_node}\n", encoding="utf-8")

    bus_devices = sysfs_root / "bus" / "pci" / "devices"
    bus_devices.mkdir(parents=True, exist_ok=True)
    link = bus_devices / bdf
    if link.exists() or link.is_symlink():
        link.unlink()
    link.symlink_to(real_dev)


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("0000:07:00.0", "0000:07:00.0"),
        ("07:00.0", "0000:07:00.0"),
        ("7:00.0", "0000:07:00.0"),
        ("0000:AF:00.1", "0000:af:00.1"),
        ("00000000:1b:00.0", "0000:1b:00.0"),
        ("0000:1b:00", "0000:1b:00.0"),
        (b"0000:3B:00.0", "0000:3b:00.0"),
        (b"07:00.1", "0000:07:00.1"),
        ("0001:02:03.4", "0001:02:03.4"),
        ("  0000:3b:00.0 \n", "0000:3b:00.0"),
        ("", None),
        (b"", None),
        (None, None),
        ("07:00", None),
        ("not-a-bdf", None),
        ("0000:zz:00.0", None),
        ("0000:01:20.0", None),
        ("0000:01:00.8", None),
    ],
)
def test_normalize_pci_bdf(raw: str | None, expected: str | None):
    assert normalize_pci_bdf(raw) == expected


def test_compute_gpu_nic_distances_all_levels(tmp_path):
    sysfs = tmp_path / "sys"

    # NUMA 0, Root pci0000:00, Switch 0000:01:00.0:
    # - GPU0 and NIC0 directly behind the same immediate bridge 0000:02:00.0 -> PIX (10)
    # - NIC1 behind a sibling bridge 0000:02:01.0 under the same switch 0000:01:00.0 -> PXB (20)
    # - NIC2 behind a different root port 0000:00:02.0 under the same host bridge pci0000:00 -> PHB (30)
    # - NIC3 under a different host bridge pci0000:17 on the SAME NUMA node 0 -> NODE (40)
    # - NIC4 under a different host bridge pci0000:80 on NUMA node 1 -> SYS (50)
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:00.0",
        pci_class="0x030200",
        vendor="0x10de",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:00.1",
        pci_class="0x020700",
        vendor="0x15b3",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:01.0",
        "0000:04:00.0",
        pci_class="0x020000",
        vendor="0x15b3",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:02.0",
        "0000:05:00.0",
        pci_class="0x020700",
        vendor="0x15b3",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:17/0000:17:01.0",
        "0000:18:00.0",
        pci_class="0x020700",
        vendor="0x15b3",
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:80/0000:80:01.0",
        "0000:81:00.0",
        pci_class="0x020700",
        vendor="0x15b3",
        numa_node=1,
    )

    gpu_bdfs = ["03:00.0", "0000:99:00.0"]
    nic_bdfs = [
        "0000:03:00.0",  # SELF
        "03:00.1",  # PIX (short BDF without leading domain)
        "0000:04:00.0",  # PXB
        "0000:05:00.0",  # PHB
        "0000:18:00.0",  # NODE
        "0000:81:00.0",  # SYS
        "0000:ff:00.0",  # UNK (missing in sysfs)
        "invalid",  # UNK (malformed)
    ]

    matrix = compute_gpu_nic_distances(gpu_bdfs, nic_bdfs, sysfs_root=str(sysfs))
    assert matrix == [
        [
            int(TopologyDistanceEnum.SELF),
            int(TopologyDistanceEnum.PIX),
            int(TopologyDistanceEnum.PXB),
            int(TopologyDistanceEnum.PHB),
            int(TopologyDistanceEnum.NODE),
            int(TopologyDistanceEnum.SYS),
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
        ],
        [
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
            int(TopologyDistanceEnum.UNK),
        ],
    ]

    # Direct single-pair helper matches the matrix values.
    assert (
        get_pci_device_distance("03:00.0", "0000:03:00.1", sysfs_root=str(sysfs))
        == TopologyDistanceEnum.PIX
    )
    assert (
        get_pci_device_distance("0000:03:00.0", "0000:04:00.0", sysfs_root=str(sysfs))
        == TopologyDistanceEnum.PXB
    )
    assert (
        get_pci_device_distance("0000:03:00.0", "0000:81:00.0", sysfs_root=str(sysfs))
        == TopologyDistanceEnum.SYS
    )
    assert (
        get_pci_device_distance("0000:03:00.0", "0000:fe:00.0", sysfs_root=str(sysfs))
        == TopologyDistanceEnum.UNK
    )


def test_compute_gpu_nic_distances_empty_inputs(tmp_path):
    sysfs = tmp_path / "sys"
    assert compute_gpu_nic_distances([], ["0000:03:00.0"], sysfs_root=str(sysfs)) == []
    assert compute_gpu_nic_distances(["0000:03:00.0"], [], sysfs_root=str(sysfs)) == [
        [],
    ]


def test_compute_gpu_nic_distances_without_pci_config_file(tmp_path):
    sysfs = tmp_path / "sys"
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:01:00.0",
        include_config=False,
        numa_node=0,
    )
    _create_sysfs_pci_device(
        sysfs,
        "pci0000:00/0000:00:01.0",
        "0000:01:00.1",
        pci_class="0x020700",
        vendor="0x15b3",
        include_config=False,
        numa_node=0,
    )
    assert (
        get_pci_device_distance("0000:01:00.0", "01:00.1", sysfs_root=str(sysfs))
        == TopologyDistanceEnum.PIX
    )


def test_compute_gpu_nic_distances_via_host_root(tmp_path):
    host_root = tmp_path / "host"
    for marker in ("etc", "proc", "usr", "sys"):
        (host_root / marker).mkdir(parents=True)
    sysfs = host_root / "sys"

    def _add_rel_pci(
        topo_rel: str,
        bdf: str,
        *,
        numa_node: int,
        absolute: bool = False,
    ):
        real_dev = sysfs / "devices" / topo_rel / bdf
        real_dev.mkdir(parents=True, exist_ok=True)
        (real_dev / "numa_node").write_text(f"{numa_node}\n", encoding="utf-8")
        bus_dir = sysfs / "bus" / "pci" / "devices"
        bus_dir.mkdir(parents=True, exist_ok=True)
        link = bus_dir / bdf
        if absolute:
            link.symlink_to(f"/sys/devices/{topo_rel}/{bdf}")
        else:
            link.symlink_to(f"../../../devices/{topo_rel}/{bdf}")

    _add_rel_pci(
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:00.0",
        numa_node=0,
    )
    _add_rel_pci(
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:00.0",
        "0000:03:00.1",
        numa_node=0,
        absolute=True,
    )
    _add_rel_pci(
        "pci0000:00/0000:00:01.0/0000:01:00.0/0000:02:01.0",
        "0000:04:00.0",
        numa_node=0,
    )
    _add_rel_pci("pci0000:00/0000:00:02.0", "0000:05:00.0", numa_node=0)
    _add_rel_pci("pci0000:17/0000:17:01.0", "0000:18:00.0", numa_node=0)
    _add_rel_pci("pci0000:80/0000:80:01.0", "0000:81:00.0", numa_node=1)

    matrix = compute_gpu_nic_distances(
        ["03:00.0"],
        [
            "0000:03:00.0",
            "0000:03:00.1",
            "0000:04:00.0",
            "0000:05:00.0",
            "0000:18:00.0",
            "0000:81:00.0",
            "0000:ff:00.0",
        ],
        host_root=str(host_root),
    )
    assert matrix == [
        [
            int(TopologyDistanceEnum.SELF),
            int(TopologyDistanceEnum.PIX),
            int(TopologyDistanceEnum.PXB),
            int(TopologyDistanceEnum.PHB),
            int(TopologyDistanceEnum.NODE),
            int(TopologyDistanceEnum.SYS),
            int(TopologyDistanceEnum.UNK),
        ],
    ]
    assert (
        get_pci_device_distance(
            "0000:03:00.0",
            "0000:03:00.1",
            host_root=str(host_root),
        )
        == TopologyDistanceEnum.PIX
    )
    assert (
        get_pci_device_distance(
            "0000:03:00.0",
            "0000:81:00.0",
            host_root=str(host_root),
        )
        == TopologyDistanceEnum.SYS
    )
    # Pre-loaded local PCIDevice entries must not override host_root resolution
    # or cause local path-space mismatches when reading NUMA nodes under host_root.
    local_stale = [
        PCIDevice(
            address="0000:03:00.0",
            class_="",
            vendor="",
            path="/nonexistent/local/0000:03:00.0",
            root="pci0000:99",
            config=b"",
            switches=[],
        ),
        PCIDevice(
            address="0000:18:00.0",
            class_="",
            vendor="",
            path="/nonexistent/local/0000:18:00.0",
            root="pci0000:aa",
            config=b"",
            switches=[],
        ),
    ]
    assert (
        get_pci_device_distance(
            "0000:03:00.0",
            "0000:18:00.0",
            pci_devices=local_stale,
            host_root=str(host_root),
        )
        == TopologyDistanceEnum.NODE
    )
    # Missing host_root degrades cleanly to UNK without raising.
    missing = str(tmp_path / "missing-host")
    assert compute_gpu_nic_distances(
        ["0000:03:00.0"],
        ["0000:03:00.1"],
        host_root=missing,
    ) == [[int(TopologyDistanceEnum.UNK)]]
    assert (
        get_pci_device_distance(
            "0000:03:00.0",
            "0000:03:00.1",
            host_root=missing,
        )
        == TopologyDistanceEnum.UNK
    )
