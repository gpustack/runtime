from __future__ import annotations as __future_annotations__

import errno
import logging
import os
import stat
from typing import TYPE_CHECKING

import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer.__hostfs__ import (
    has_host_infiniband_devices,
    is_host_root_mount_path,
    mount_paths_overlap,
    normalize_host_path,
    open_host_root,
)
from gpustack_runtime.deployer.cdi.__utils__ import device_to_cdi_device_node

if TYPE_CHECKING:
    from pathlib import Path


def _make_host_root(tmp_path: Path) -> Path:
    root = tmp_path / "host"
    for marker in ("etc", "proc", "usr"):
        (root / marker).mkdir(parents=True)
    return root


def test_open_host_root_validates_markers(tmp_path):
    root = _make_host_root(tmp_path)
    with open_host_root(str(root)) as hfs:
        assert stat.S_ISDIR(hfs.stat("/etc").st_mode)

    # Missing marker fails.
    incomplete = tmp_path / "incomplete"
    (incomplete / "etc").mkdir(parents=True)
    (incomplete / "proc").mkdir(parents=True)
    with pytest.raises(FileNotFoundError):
        open_host_root(str(incomplete))

    # Non-directory marker fails.
    bad_marker = tmp_path / "bad_marker"
    (bad_marker / "etc").mkdir(parents=True)
    (bad_marker / "proc").mkdir(parents=True)
    (bad_marker / "usr").write_text("not a dir", encoding="utf-8")
    with pytest.raises(NotADirectoryError):
        open_host_root(str(bad_marker))

    # Empty path fails.
    with pytest.raises(ValueError, match="must not be empty"):
        open_host_root("")


def test_normalize_host_path():
    assert normalize_host_path("/") == []
    assert normalize_host_path("///") == []
    assert normalize_host_path("/etc//hccl_rootinfo.json/") == [
        "etc",
        "hccl_rootinfo.json",
    ]
    assert normalize_host_path("/./lib/./route.conf") == ["lib", "route.conf"]

    with pytest.raises(ValueError, match="must not be empty"):
        normalize_host_path("")
    with pytest.raises(ValueError, match="NUL"):
        normalize_host_path("/etc/a\x00b")
    with pytest.raises(ValueError, match=r"\.\."):
        normalize_host_path("/etc/../etc/hccl_rootinfo.json")


def test_hostfs_resolves_intermediate_symlinks_inside_root(tmp_path):
    root = _make_host_root(tmp_path)
    (root / "usr" / "lib").mkdir(parents=True)
    (root / "usr" / "lib" / "route.conf").write_text("route\n", encoding="utf-8")

    # Absolute symlink /lib -> /usr/lib resolved strictly inside root.
    (root / "lib").symlink_to("/usr/lib")
    # Relative symlink lib-rel -> usr/lib resolved strictly inside root.
    (root / "lib-rel").symlink_to("usr/lib")

    with open_host_root(str(root)) as hfs:
        assert stat.S_ISREG(hfs.lstat("/lib/route.conf").st_mode)
        assert stat.S_ISREG(hfs.lstat("/lib-rel/route.conf").st_mode)
        assert hfs.read_regular_file("/lib/route.conf", 1024) == b"route\n"
        assert hfs.read_regular_file("/lib-rel/route.conf", 1024) == b"route\n"


def test_hostfs_rejects_leaf_symlink_directory_fifo_and_oversized(tmp_path):
    root = _make_host_root(tmp_path)
    real_file = root / "etc" / "real.json"
    real_file.write_text('{"version": "2.0"}', encoding="utf-8")
    (root / "etc" / "link.json").symlink_to("real.json")
    (root / "etc" / "subdir").mkdir()
    os.mkfifo(root / "etc" / "pipe")

    exact = b"x" * 16
    (root / "etc" / "exact.bin").write_bytes(exact)
    (root / "etc" / "too_big.bin").write_bytes(b"x" * 17)

    with open_host_root(str(root)) as hfs:
        assert stat.S_ISLNK(hfs.lstat("/etc/link.json").st_mode)
        assert not stat.S_ISREG(hfs.lstat("/etc/link.json").st_mode)

        with pytest.raises(OSError, match="not a regular file"):
            hfs.read_regular_file("/etc/link.json", 1024)
        with pytest.raises(OSError, match="not a regular file"):
            hfs.read_regular_file("/etc/subdir", 1024)
        with pytest.raises(OSError, match="not a regular file"):
            hfs.read_regular_file("/etc/pipe", 1024)

        assert hfs.read_regular_file("/etc/exact.bin", 16) == exact
        with pytest.raises(ValueError, match="exceeds limit"):
            hfs.read_regular_file("/etc/too_big.bin", 16)


def test_hostfs_blocks_symlink_escape_and_loops(tmp_path):
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")

    root = _make_host_root(tmp_path)
    (root / "escape").symlink_to("../")
    (root / "loop_a").symlink_to("loop_b")
    (root / "loop_b").symlink_to("loop_a")

    with open_host_root(str(root)) as hfs:
        with pytest.raises(PermissionError, match="escapes host root"):
            hfs.lstat("/escape/secret.txt")

        with pytest.raises(OSError, match="symlink hops") as exc_info:
            hfs.lstat("/loop_a/file")
        assert exc_info.value.errno == errno.ELOOP


def test_hostfs_realpath_resolves_and_confines_symlinks(tmp_path):
    root = _make_host_root(tmp_path)
    target_dir = (
        root / "sys" / "devices" / "pci0000:00" / "0000:00:01.0" / "0000:03:00.0"
    )
    target_dir.mkdir(parents=True)
    bus_dir = root / "sys" / "bus" / "pci" / "devices"
    bus_dir.mkdir(parents=True)
    (bus_dir / "0000:03:00.0").symlink_to(
        "../../../devices/pci0000:00/0000:00:01.0/0000:03:00.0",
    )
    (bus_dir / "abs-link").symlink_to(
        "/sys/devices/pci0000:00/0000:00:01.0/0000:03:00.0",
    )
    (bus_dir / "dot-link").symlink_to(".")
    (bus_dir / "escape").symlink_to("../../../../..")
    (root / "loop_a").symlink_to("loop_b")
    (root / "loop_b").symlink_to("loop_a")

    with open_host_root(str(root)) as hfs:
        assert hfs.realpath("/") == "/"
        assert (
            hfs.realpath("/sys/bus/pci/devices/0000:03:00.0")
            == "/sys/devices/pci0000:00/0000:00:01.0/0000:03:00.0"
        )
        assert (
            hfs.realpath("/sys/bus/pci/devices/abs-link")
            == "/sys/devices/pci0000:00/0000:00:01.0/0000:03:00.0"
        )
        assert hfs.realpath("/sys/bus/pci/devices/dot-link") == "/sys/bus/pci/devices"
        with pytest.raises(PermissionError, match="escapes host root"):
            hfs.realpath("/sys/bus/pci/devices/escape")
        with pytest.raises(OSError, match="symlink hops") as exc_info:
            hfs.realpath("/loop_a")
        assert exc_info.value.errno == errno.ELOOP


def test_is_host_root_mount_path(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host")
    assert is_host_root_mount_path("/host")
    assert is_host_root_mount_path("/host/")
    assert is_host_root_mount_path("//host//")
    assert not is_host_root_mount_path("/host/data")
    assert not is_host_root_mount_path("/etc")
    assert not is_host_root_mount_path("")
    assert not is_host_root_mount_path(None)

    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/custom-host/")
    assert is_host_root_mount_path("/custom-host")
    assert not is_host_root_mount_path("/host")

    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    assert not is_host_root_mount_path("/host")

    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/")
    assert not is_host_root_mount_path("/")


def test_has_host_infiniband_devices(tmp_path, monkeypatch, caplog):
    root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(root))

    # Absent inside the mounted host root -> False, even if local host has IB.
    assert not has_host_infiniband_devices()

    # Regular file at /dev/infiniband is rejected.
    (root / "dev").mkdir()
    (root / "dev" / "infiniband").write_text("not a dir", encoding="utf-8")
    assert not has_host_infiniband_devices()

    # Directory at /dev/infiniband inside the host root -> True.
    (root / "dev" / "infiniband").unlink()
    (root / "dev" / "infiniband").mkdir()
    assert has_host_infiniband_devices()

    # Fallback to local path when host root is unavailable, logging at debug level.
    missing_root = str(tmp_path / "missing-host")
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT",
        missing_root,
    )
    local_ib = tmp_path / "local-infiniband"
    with caplog.at_level(logging.DEBUG, logger="gpustack_runtime.deployer.__hostfs__"):
        assert not has_host_infiniband_devices(dev_path=str(local_ib))
    assert any(missing_root in record.message for record in caplog.records)
    local_ib.mkdir()
    assert has_host_infiniband_devices(dev_path=str(local_ib))
    assert not has_host_infiniband_devices(dev_path="")

    # Host root "/" skips open_host_root and inspects the local path directly.
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger="gpustack_runtime.deployer.__hostfs__"):
        assert has_host_infiniband_devices(dev_path=str(local_ib), host_root="/")
    assert caplog.records == []


@pytest.mark.parametrize(
    "a, b, expected",
    [
        # Empty or None paths never overlap.
        (None, None, False),
        (None, "/etc", False),
        ("/etc", None, False),
        ("", "/etc", False),
        ("/etc", "", False),
        ("", "", False),
        # Exact match after POSIX normalization.
        ("/", "/", True),
        ("///", "/", True),
        ("/etc/hixlep", "/etc/hixlep", True),
        ("/etc/hixlep/", "/etc//hixlep", True),
        ("/etc/./hixlep", "/etc/hixlep", True),
        # Ancestor / descendant path-component overlap.
        ("/etc", "/etc/hixlep", True),
        ("/etc/hixlep", "/etc", True),
        ("/etc/hixlep/ub_endpoint_npu_0.json", "/etc/hixlep", True),
        ("/etc/hixlep", "/etc/hixlep/ub_endpoint_npu_0.json", True),
        ("/", "/etc/hixlep", True),
        ("/etc/hixlep", "/", True),
        ("/usr/local/Ascend", "/usr/local/Ascend/driver", True),
        # Sibling prefixes must not overlap.
        ("/etc/hixlep", "/etc/hixlep2", False),
        ("/etc/hixlep2", "/etc/hixlep", False),
        ("/usr/local/Ascend/driver", "/usr/local/Ascend/driver-old", False),
        ("/etc", "/etc2", False),
        # Non-absolute / relative edge cases without false overlaps against "/".
        ("/", "etc/hixlep", False),
        ("etc/hixlep", "/", False),
        ("/etc", "etc", False),
        ("etc", "/etc/hixlep", False),
        ("etc", "etc/hixlep", True),
        ("etc/hixlep", "etc", True),
        ("etc", "etc2", False),
        (".", "/", False),
        (".", "etc", False),
    ],
)
def test_mount_paths_overlap(a: str | None, b: str | None, expected: bool):
    assert mount_paths_overlap(a, b) is expected


def test_device_to_cdi_device_node_path_mapping(tmp_path: Path):
    host_node = tmp_path / "davinci_manager_docker"
    os.mkfifo(host_node)

    cdn_default = device_to_cdi_device_node(str(host_node))
    assert cdn_default is not None
    assert cdn_default.path == str(host_node)
    assert cdn_default.host_path is None
    assert "hostPath" not in cdn_default

    cdn_same = device_to_cdi_device_node(
        str(host_node),
        container_path=str(host_node),
    )
    assert cdn_same is not None
    assert cdn_same.path == str(host_node)
    assert cdn_same.host_path is None
    assert "hostPath" not in cdn_same

    cdn_empty = device_to_cdi_device_node(
        str(host_node),
        container_path="",
    )
    assert cdn_empty is not None
    assert cdn_empty.path == str(host_node)
    assert cdn_empty.host_path is None
    assert "hostPath" not in cdn_empty

    cdn_mapped = device_to_cdi_device_node(
        str(host_node),
        container_path="/dev/davinci_manager",
    )
    assert cdn_mapped is not None
    assert cdn_mapped.path == "/dev/davinci_manager"
    assert cdn_mapped.host_path == str(host_node)
    assert cdn_mapped["hostPath"] == str(host_node)

    regular = tmp_path / "regular"
    regular.write_text("not a device", encoding="utf-8")
    assert device_to_cdi_device_node(str(tmp_path / "missing")) is None
    assert device_to_cdi_device_node(str(regular)) is None
