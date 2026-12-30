# The ranktable cases below read the module's own private constants, which is
# the point: the warning and the mount list must agree on one path.
# ruff: noqa: SLF001

from pathlib import Path

import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer.cdi import ascend as cdi_ascend
from gpustack_runtime.deployer.cdi.__types__ import (
    Config,
    ConfigDeviceNode,
    ConfigMount,
)
from gpustack_runtime.detector import Device, ManufacturerEnum


def _ascend_device(
    index: int | None,
    soc_name: str,
    *,
    logic_id: int | None = None,
    physical_id: int | None = None,
    include_logic_id: bool = False,
    include_physical_id: bool = True,
    hccl_topo_file_path: str | None = None,
) -> Device:
    appendix: dict[str, object] = {"arch_family": soc_name}
    if include_physical_id:
        appendix["physical_id"] = index if physical_id is None else physical_id
    elif physical_id is not None:
        appendix["physical_id"] = physical_id
    if include_logic_id or logic_id is not None:
        appendix["logic_id"] = index if logic_id is None else logic_id
    if hccl_topo_file_path is not None:
        appendix["hccl_topo_file_path"] = hccl_topo_file_path
    return Device(
        manufacturer=ManufacturerEnum.ASCEND,
        index=index,
        name=soc_name,
        appendix=appendix,
    )


def _make_host_root(tmp_path: Path) -> Path:
    root = tmp_path / "host"
    for marker in ("etc", "proc", "usr"):
        (root / marker).mkdir(parents=True)
    return root


# ---------------------------------------------------------------------------
# The A5 mount profile.
# ---------------------------------------------------------------------------


@pytest.fixture
def synthetic_host(monkeypatch, tmp_path):
    """
    Make the generator's host probes answer for every path it asks about, so
    the mount list reflects the code's intent rather than the test machine.
    """
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    monkeypatch.setattr(
        cdi_ascend,
        "device_to_cdi_device_node",
        lambda path, container_path=None: ConfigDeviceNode(
            path=container_path or path,
            host_path=path if container_path and container_path != path else None,
        ),
    )
    monkeypatch.setattr(
        cdi_ascend,
        "path_to_cdi_device_nodes",
        lambda path: [ConfigDeviceNode(path=path)],
    )
    monkeypatch.setattr(
        cdi_ascend,
        "path_to_cdi_mount",
        lambda path, ignore_notfound=False: ConfigMount(  # noqa: ARG005
            host_path=path,
            container_path=path,
            options=["ro"],
        ),
    )
    monkeypatch.setattr(
        cdi_ascend,
        "glob_to_cdi_mounts",
        lambda pattern: [ConfigMount(host_path=pattern, options=["ro"])],
    )
    return host_root


def _mount_targets(cfg: Config) -> set[str]:
    return {m.container_path for m in cfg.container_edits.mounts}


def test_a5_omits_incompatible_or_absent_host_files(synthetic_host):
    """
    A5 loads libhccl_v2, which rejects a 1.0 ranktable with EI0014 rather than
    ignoring it, so stale ranktables and absent route.conf must be omitted.
    """
    (synthetic_host / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "1.0"}',
        encoding="utf-8",
    )

    cfg = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend950PR")],
    )

    assert cfg is not None
    targets = _mount_targets(cfg)
    assert cdi_ascend._HCCL_RANKTABLE_PATH not in targets
    assert cdi_ascend._ROUTE_CONF_PATH not in targets
    # The rest of the vendor's named list is untouched.
    assert cdi_ascend._ASCEND_DRIVER_PATH in targets
    assert "/usr/local/dcmi" in targets
    assert "/usr/local/bin/npu-smi" in targets


def test_a5_mounts_eligible_v2_ranktable_and_route_conf(synthetic_host):
    """
    A5 mounts /etc/hccl_rootinfo.json (version 2.0) and /lib/route.conf
    read-only using native host paths when both pass host-root inspection.
    """
    (synthetic_host / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "2.0"}',
        encoding="utf-8",
    )
    (synthetic_host / "usr" / "lib").mkdir(parents=True)
    (synthetic_host / "usr" / "lib" / "route.conf").write_text(
        "route-data\n",
        encoding="utf-8",
    )
    # Merged-usr host symlink /lib -> /usr/lib resolved strictly inside host root.
    (synthetic_host / "lib").symlink_to("/usr/lib")

    cfg = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend950PR")],
    )

    assert cfg is not None
    mounts = {m.container_path: m for m in cfg.container_edits.mounts}
    assert cdi_ascend._HCCL_RANKTABLE_PATH in mounts
    assert (
        mounts[cdi_ascend._HCCL_RANKTABLE_PATH].host_path
        == cdi_ascend._HCCL_RANKTABLE_PATH
    )
    assert "ro" in mounts[cdi_ascend._HCCL_RANKTABLE_PATH].options
    assert cdi_ascend._ROUTE_CONF_PATH in mounts
    assert mounts[cdi_ascend._ROUTE_CONF_PATH].host_path == cdi_ascend._ROUTE_CONF_PATH
    assert "ro" in mounts[cdi_ascend._ROUTE_CONF_PATH].options


def test_a5_evaluates_ranktable_and_route_conf_independently(synthetic_host):
    """An invalid ranktable must not block mounting an eligible route.conf."""
    (synthetic_host / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "1.0"}',
        encoding="utf-8",
    )
    (synthetic_host / "lib").mkdir()
    (synthetic_host / "lib" / "route.conf").write_text("ok\n", encoding="utf-8")

    cfg = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend950PR")],
    )

    assert cfg is not None
    targets = _mount_targets(cfg)
    assert cdi_ascend._HCCL_RANKTABLE_PATH not in targets
    assert cdi_ascend._ROUTE_CONF_PATH in targets


def test_non_a5_keeps_existing_rules_and_skips_route_conf(synthetic_host):
    """Older generations keep their ranktable rule and never add /lib/route.conf."""
    (synthetic_host / "lib").mkdir()
    (synthetic_host / "lib" / "route.conf").write_text("ok\n", encoding="utf-8")

    cfg = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend910B4")],
    )

    assert cfg is not None
    targets = _mount_targets(cfg)
    assert cdi_ascend._HCCL_RANKTABLE_PATH in targets
    assert cdi_ascend._ROUTE_CONF_PATH not in targets


@pytest.mark.usefixtures("synthetic_host")
def test_only_a5_gets_the_ub_user_space_mounts():
    """
    Unchanged behaviour, asserted here because the A5 branch was restructured
    around it: UB user-space libraries are mounted for A5 only, and host libnl
    is never mounted so it cannot shadow a container image's own copy.
    """
    a5 = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend950PR")],
    )
    a2 = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend910B4")],
    )

    a5_targets = _mount_targets(a5)
    assert "/usr/lib64/liburma*" in a5_targets
    assert not any("libnl" in target for target in a5_targets)
    assert "/usr/lib64/liburma*" not in _mount_targets(a2)


@pytest.mark.usefixtures("synthetic_host")
def test_only_a5_names_the_library_paths_for_the_loader():
    """
    An A5 container's UB libraries are bind-mounted into /usr/lib64, which a
    Debian/Ubuntu image does not search (multiarch uses /usr/lib/<triplet>),
    so a CDI spec that mounts them must also name the directory — and the
    driver directories ahead of it — the way the operator's own CDI spec
    does. CDI fills an env name only when the container does not already
    carry it, so an image declaring its own LD_LIBRARY_PATH keeps it.
    """
    a5 = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend950PR")],
    )
    a2 = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend910B4")],
    )

    def _env_map(cfg: Config) -> dict[str, str]:
        return {
            entry.split("=", 1)[0]: entry.split("=", 1)[1]
            for entry in (cfg.container_edits.env or [])
        }

    assert _env_map(a5)["LD_LIBRARY_PATH"] == (
        "/usr/local/Ascend/driver/lib64/common:"
        "/usr/local/Ascend/driver/lib64/driver:"
        "/usr/lib64"
    )
    assert "LD_LIBRARY_PATH" not in _env_map(a2)


# ---------------------------------------------------------------------------
# The warning -- the only thing that reaches the default Env path.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name, version, soc_name, expected",
    [
        ("a5 with a stale A2 table", "1.0", "Ascend950PR", True),
        ("a5 with an A3 table", "1.2", "Ascend950PR", True),
        ("a5 with the right table", "2.0", "Ascend950PR", False),
        # An absent file is the healthy host: a node that never ran
        # mindcluster-tools has nothing to be wrong.
        ("a5 with no table at all", None, "Ascend950PR", False),
        # Only the A5 row of the generation mapping has a measured failure.
        ("a2 with its own table", "1.0", "Ascend910B4", False),
    ],
)
def test_warn_incompatible_ranktable(name, version, soc_name, expected, monkeypatch):
    monkeypatch.setattr(cdi_ascend, "read_ranktable_version", lambda: version)
    monkeypatch.setattr(
        cdi_ascend,
        "detect_devices",
        # Scoped to Ascend: the warning must not pay for a whole-host probe.
        lambda manufacturer: (
            [_ascend_device(0, soc_name)]
            if manufacturer == ManufacturerEnum.ASCEND
            else []
        ),
    )
    cdi_ascend.warn_incompatible_ranktable.cache_clear()

    msg = cdi_ascend.warn_incompatible_ranktable()

    assert (msg is not None) == expected, f"case {name}"
    if expected:
        assert "EI0014" in msg, "the warning must name the error the operator sees"


def test_warn_incompatible_ranktable_does_not_detect_without_the_file(monkeypatch):
    """A host without the file must not pay for device detection."""
    monkeypatch.setattr(cdi_ascend, "read_ranktable_version", lambda: None)

    calls = []

    def _detect(manufacturer):
        calls.append(manufacturer)
        return []

    monkeypatch.setattr(cdi_ascend, "detect_devices", _detect)
    cdi_ascend.warn_incompatible_ranktable.cache_clear()

    assert cdi_ascend.warn_incompatible_ranktable() is None
    assert calls == [], "detection must not run when there is no ranktable"


def test_warn_incompatible_ranktable_warns_once(monkeypatch):
    """It runs per deploy, so it has to stay quiet after the first time."""
    monkeypatch.setattr(cdi_ascend, "read_ranktable_version", lambda: "1.0")
    monkeypatch.setattr(
        cdi_ascend,
        "detect_devices",
        lambda manufacturer: [_ascend_device(0, "Ascend950PR")],  # noqa: ARG005
    )
    cdi_ascend.warn_incompatible_ranktable.cache_clear()

    warnings = []
    monkeypatch.setattr(cdi_ascend.logger, "warning", warnings.append)

    for _ in range(3):
        cdi_ascend.warn_incompatible_ranktable()

    assert len(warnings) == 1, f"warned {len(warnings)} times, expected once"


@pytest.mark.parametrize(
    "name, content, expected",
    [
        ("well formed", '{"version": "1.0"}', "1.0"),
        ("v2 table", '{"version": "2.0"}', "2.0"),
        ("no version key", '{"server_count": "1"}', None),
        ("not an object", "[]", None),
        ("not json", "{", None),
        ("version not a string", '{"version": 1.0}', None),
    ],
)
def test_read_ranktable_version(name, content, expected, tmp_path):
    host_root = _make_host_root(tmp_path)
    (host_root / "etc" / "hccl_rootinfo.json").write_text(content, encoding="utf-8")

    assert cdi_ascend.read_ranktable_version(host_root=str(host_root)) == expected, (
        f"case {name}"
    )


def test_read_ranktable_version_rejects_symlink_and_oversized(tmp_path):
    host_root = _make_host_root(tmp_path)
    target = host_root / "etc" / "real.json"
    target.write_text('{"version": "2.0"}', encoding="utf-8")
    link = host_root / "etc" / "hccl_rootinfo.json"
    link.symlink_to("real.json")

    assert cdi_ascend.read_ranktable_version(host_root=str(host_root)) is None

    link.unlink()
    oversized = '{"version": "2.0", "pad": "' + ("a" * (1024 * 1024)) + '"}'
    link.write_text(oversized, encoding="utf-8")
    assert cdi_ascend.read_ranktable_version(host_root=str(host_root)) is None


def test_read_ranktable_version_missing_file_or_host_root(tmp_path):
    host_root = _make_host_root(tmp_path)
    assert cdi_ascend.read_ranktable_version(host_root=str(host_root)) is None
    assert (
        cdi_ascend.read_ranktable_version(host_root=str(tmp_path / "missing-host"))
        is None
    )


# ---------------------------------------------------------------------------
# Mixed A2+A5 CDI addressing, /etc/hixlep, and driver mount helper.
# ---------------------------------------------------------------------------


def test_mixed_a2_and_a5_cdi_selects_physical_vs_logic_id_and_omits_topo_env(
    synthetic_host,  # noqa: ARG001
):
    devices = [
        _ascend_device(
            0,
            "Ascend910B4",
            logic_id=0,
            physical_id=2,
        ),
        _ascend_device(
            4,
            "Ascend950PR",
            logic_id=0,
            physical_id=4,
            hccl_topo_file_path="/usr/local/Ascend/driver/topo/950/atlas_850_1.json",
        ),
        # Synthetic A5 device without logic_id falls back to dev.index (not physical_id).
        _ascend_device(
            3,
            "Ascend950DT",
            physical_id=7,
        ),
    ]

    cfg = cdi_ascend.AscendGenerator().generate(devices=devices)

    assert cfg is not None
    by_name = {d.name: d for d in cfg.devices}
    assert [d.name for d in cfg.devices] == ["2", "0", "3", "all"]
    assert [n.path for n in by_name["2"].container_edits.device_nodes] == [
        "/dev/davinci2",
    ]
    assert [n.path for n in by_name["0"].container_edits.device_nodes] == [
        "/dev/davinci0",
    ]
    assert [n.path for n in by_name["3"].container_edits.device_nodes] == [
        "/dev/davinci3",
    ]
    assert [n.path for n in by_name["all"].container_edits.device_nodes] == [
        "/dev/davinci2",
        "/dev/davinci0",
        "/dev/davinci3",
    ]
    # HCCL_TOPO_FILE_PATH must never be placed in CDI containerEdits.env; the
    # A5 loader path is the only other entry an A5 device set carries.
    assert cfg.container_edits.env == [
        "ASCEND_VISIBLE_DEVICES=void",
        "LD_LIBRARY_PATH=/usr/local/Ascend/driver/lib64/common:"
        "/usr/local/Ascend/driver/lib64/driver:/usr/lib64",
    ]


def test_cdi_skips_devices_without_valid_id(synthetic_host):  # noqa: ARG001
    invalid_only = [
        _ascend_device(
            None,
            "Ascend950PR",
            physical_id=4,
        ),
        _ascend_device(
            1,
            "Ascend910B4",
            logic_id=1,
            include_physical_id=False,
        ),
    ]
    assert cdi_ascend.AscendGenerator().generate(devices=invalid_only) is None

    valid_a5 = _ascend_device(
        5,
        "Ascend950DT",
        logic_id=0,
        physical_id=5,
    )
    cfg = cdi_ascend.AscendGenerator().generate(devices=[*invalid_only, valid_a5])
    assert cfg is not None
    assert [d.name for d in cfg.devices] == ["0", "all"]
    assert [n.path for n in cfg.devices[0].container_edits.device_nodes] == [
        "/dev/davinci0",
    ]


def test_cdi_computes_is_a5_only_over_surviving_devices(synthetic_host):
    (synthetic_host / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "1.0"}',
        encoding="utf-8",
    )
    (synthetic_host / "etc" / "hixlep").mkdir()
    (synthetic_host / "lib").mkdir(exist_ok=True)
    (synthetic_host / "lib" / "route.conf").write_text("route\n", encoding="utf-8")

    skipped_a5 = Device(
        manufacturer=ManufacturerEnum.ASCEND,
        index=None,
        name="Ascend950PR",
        appendix={"arch_family": "Ascend950PR"},
    )
    valid_a2 = _ascend_device(0, "Ascend910B4", logic_id=0, physical_id=0)

    cfg = cdi_ascend.AscendGenerator().generate(devices=[skipped_a5, valid_a2])
    assert cfg is not None
    targets = _mount_targets(cfg)
    assert "/etc/hccl_rootinfo.json" in targets
    assert "/etc/hixlep" not in targets
    assert "/lib/route.conf" not in targets


def test_a5_cdi_mounts_eligible_hixlep_directory_and_non_a5_skips_it(synthetic_host):
    (synthetic_host / "etc" / "hixlep").mkdir()

    a5_cfg = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend950PR")],
    )
    a2_cfg = cdi_ascend.AscendGenerator().generate(
        devices=[_ascend_device(0, "Ascend910B4")],
    )

    assert a5_cfg is not None
    a5_mounts = {m.container_path: m for m in a5_cfg.container_edits.mounts}
    assert "/etc/hixlep" in a5_mounts
    assert a5_mounts["/etc/hixlep"].host_path == "/etc/hixlep"
    assert "ro" in a5_mounts["/etc/hixlep"].options
    assert a2_cfg is not None
    assert "/etc/hixlep" not in _mount_targets(a2_cfg)


def test_resolve_a5_conditional_mounts_hixlep_dir_symlink_file_and_missing(tmp_path):
    host_root = _make_host_root(tmp_path)

    # Absent.
    assert cdi_ascend.resolve_a5_conditional_mounts(host_root=str(host_root)) == []

    # Regular file at /etc/hixlep must be rejected.
    hixlep = host_root / "etc" / "hixlep"
    hixlep.write_text("not-a-dir\n", encoding="utf-8")
    assert cdi_ascend.resolve_a5_conditional_mounts(host_root=str(host_root)) == []

    # Symlink to a directory at /etc/hixlep must be rejected.
    hixlep.unlink()
    real_dir = host_root / "etc" / "hixlep-real"
    real_dir.mkdir()
    hixlep.symlink_to("hixlep-real")
    assert cdi_ascend.resolve_a5_conditional_mounts(host_root=str(host_root)) == []

    # Real directory at /etc/hixlep is accepted independently of invalid ranktable.
    hixlep.unlink()
    hixlep.mkdir()
    (host_root / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "1.0"}',
        encoding="utf-8",
    )
    assert cdi_ascend.resolve_a5_conditional_mounts(host_root=str(host_root)) == [
        "/etc/hixlep",
    ]

    # Disabled or missing host root skips all mounts cleanly.
    assert cdi_ascend.resolve_a5_conditional_mounts(host_root="") == []
    assert (
        cdi_ascend.resolve_a5_conditional_mounts(host_root=str(tmp_path / "missing"))
        == []
    )


def test_resolve_ascend_driver_mount_dir_symlink_file_and_missing(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    ascend_parent = host_root / "usr" / "local" / "Ascend"
    ascend_parent.mkdir(parents=True)
    driver = ascend_parent / "driver"

    # Absent.
    assert cdi_ascend.resolve_ascend_driver_mount(host_root=str(host_root)) is None

    # Regular file must be rejected.
    driver.write_text("not-a-dir\n", encoding="utf-8")
    assert cdi_ascend.resolve_ascend_driver_mount(host_root=str(host_root)) is None

    # Symlink to a real directory must be rejected.
    driver.unlink()
    real_driver = ascend_parent / "driver-real"
    real_driver.mkdir()
    driver.symlink_to("driver-real")
    assert cdi_ascend.resolve_ascend_driver_mount(host_root=str(host_root)) is None

    # Real directory is accepted.
    driver.unlink()
    driver.mkdir()
    assert (
        cdi_ascend.resolve_ascend_driver_mount(host_root=str(host_root))
        == "/usr/local/Ascend/driver"
    )

    # Default host_root uses envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT.
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    assert cdi_ascend.resolve_ascend_driver_mount() == "/usr/local/Ascend/driver"

    # Disabled or missing host root returns None.
    assert cdi_ascend.resolve_ascend_driver_mount(host_root="") is None
    assert (
        cdi_ascend.resolve_ascend_driver_mount(host_root=str(tmp_path / "missing"))
        is None
    )
