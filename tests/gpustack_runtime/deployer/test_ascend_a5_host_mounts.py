# ruff: noqa: SLF001

from pathlib import Path
from types import SimpleNamespace

import docker.errors
import kubernetes.client
import podman.errors
import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer import docker as docker_deployer
from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerEnv,
    ContainerExecution,
    ContainerFile,
    ContainerMount,
    ContainerMountModeEnum,
    ContainerProfileEnum,
    ContainerResources,
    Deployer,
    DevicesMaterial,
)
from gpustack_runtime.deployer.cdi import ascend as cdi_ascend
from gpustack_runtime.deployer.docker import DockerDeployer, DockerWorkloadPlan
from gpustack_runtime.deployer.kubernetes import KubernetesDeployer
from gpustack_runtime.deployer.podman import PodmanDeployer, PodmanWorkloadPlan
from gpustack_runtime.detector import ManufacturerEnum
from tests.gpustack_runtime.deployer.test_container_spec_recreation import (
    _make_deployer,
)

_DEFAULT_A5_TOPO = "/usr/local/Ascend/driver/topo/950/atlas_850_1.json"


def _make_host_root(tmp_path: Path) -> Path:
    root = tmp_path / "host"
    for marker in ("etc", "proc", "usr"):
        (root / marker).mkdir(parents=True)
    return root


def _populate_all_a5_host_paths(host_root: Path) -> None:
    (host_root / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "2.0"}',
        encoding="utf-8",
    )
    (host_root / "usr" / "lib").mkdir(parents=True, exist_ok=True)
    (host_root / "usr" / "lib" / "route.conf").write_text("route\n", encoding="utf-8")
    lib_link = host_root / "lib"
    if not lib_link.exists() and not lib_link.is_symlink():
        lib_link.symlink_to("/usr/lib")
    (host_root / "etc" / "hixlep").mkdir(exist_ok=True)
    (host_root / "usr" / "local" / "Ascend" / "driver").mkdir(
        parents=True,
        exist_ok=True,
    )


def _ascend_materials(
    arch_family: str,
    *,
    hccl_topo_file_path: str | None = None,
) -> dict[str, DevicesMaterial]:
    return {
        "ASCEND_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.ASCEND,
            runtime_env="ASCEND_VISIBLE_DEVICES",
            backend_env=["ASCEND_RT_VISIBLE_DEVICES", "NPU_VISIBLE_DEVICES"],
            cdi="huawei.com/npu",
            runtime_values={"0": "0", "1": "1"},
            backend_values={
                "ASCEND_RT_VISIBLE_DEVICES": {"0": "0", "1": "1"},
                "NPU_VISIBLE_DEVICES": {"0": "0", "1": "1"},
            },
            arch_families={"0": arch_family, "1": arch_family},
            hccl_topo_file_path=hccl_topo_file_path,
        ),
    }


def _nvidia_materials() -> dict[str, DevicesMaterial]:
    return {
        "NVIDIA_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.NVIDIA,
            runtime_env="NVIDIA_VISIBLE_DEVICES",
            backend_env=["CUDA_VISIBLE_DEVICES"],
            cdi="nvidia.com/gpu",
            runtime_values={"0": "GPU-0"},
            backend_values={"CUDA_VISIBLE_DEVICES": {"0": "0"}},
            arch_families={"0": "Hopper"},
        ),
    }


def _deployer(cls, materials: dict[str, DevicesMaterial] | None = None):
    deployer = object.__new__(cls)
    Deployer.__init__(deployer, "test")
    deployer._materials = materials
    return deployer


class _FakeContainers:
    def __init__(self, not_found, created: list[dict]):
        self._not_found = not_found
        self._created = created

    def get(self, name):
        raise self._not_found(name)

    def create(self, **kwargs):
        self._created.append(kwargs)
        return SimpleNamespace(
            name=kwargs.get("name"),
            put_archive=lambda **_kw: True,
        )


def _create_docker_container(
    materials: dict[str, DevicesMaterial],
    container: Container,
    monkeypatch,
    mutate_create_options=None,
    policy: str = "Env",
) -> dict:
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
        policy,
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DOCKER_CDI_SPECS_GENERATE", False)
    created: list[dict] = []
    deployer = _deployer(DockerDeployer, materials)
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(docker.errors.NotFound, created),
    )
    deployer._get_image = lambda *_args, **_kwargs: container.image
    deployer._mutate_create_options = (
        mutate_create_options
        if mutate_create_options is not None
        else (lambda opts: opts)
    )

    containers = [container]
    if container.profile == ContainerProfileEnum.INIT:
        containers.append(
            Container(
                name="run-placeholder",
                image="gpustack/runner:latest",
                profile=ContainerProfileEnum.RUN,
            ),
        )
    workload = DockerWorkloadPlan(name="test", containers=containers)
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))
    return created[0]


def _create_podman_container(
    materials: dict[str, DevicesMaterial],
    container: Container,
    monkeypatch,
    mutate_create_options=None,
) -> dict:
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_PODMAN_CDI_SPECS_GENERATE", False)
    created: list[dict] = []
    deployer = _deployer(PodmanDeployer, materials)
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(podman.errors.NotFound, created),
    )
    deployer._get_image = lambda *_args, **_kwargs: container.image
    deployer._mutate_create_options = (
        mutate_create_options
        if mutate_create_options is not None
        else (lambda opts: opts)
    )

    containers = [container]
    if container.profile == ContainerProfileEnum.INIT:
        containers.append(
            Container(
                name="run-placeholder",
                image="gpustack/runner:latest",
                profile=ContainerProfileEnum.RUN,
            ),
        )
    workload = PodmanWorkloadPlan(name="test", containers=containers)
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))
    return created[0]


def _container(
    resources: dict | None = None,
    *,
    privileged: bool = False,
    mounts: list[ContainerMount] | None = None,
    files: list[ContainerFile] | None = None,
    container_envs: list[ContainerEnv] | None = None,
    profile: ContainerProfileEnum = ContainerProfileEnum.RUN,
) -> Container:
    res = None
    if resources is not None:
        res = ContainerResources()
        res.update(resources)
    return Container(
        name="default",
        image="gpustack/runner:latest",
        profile=profile,
        execution=ContainerExecution(privileged=privileged),
        envs=container_envs,
        resources=res,
        mounts=mounts,
        files=files,
    )


@pytest.mark.parametrize(
    "requested, privileged",
    [
        ("0", False),
        (0, False),
        ("0,1", False),
        ("all", False),
        ("0", True),
    ],
)
def test_docker_env_a5_mounts_eligible_host_files_read_only(
    tmp_path,
    monkeypatch,
    requested,
    privileged,
):
    host_root = _make_host_root(tmp_path)
    _populate_all_a5_host_paths(host_root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container({"huawei.com/devices": requested}, privileged=privileged),
        monkeypatch,
    )

    # All eligible A5 conditional paths (including /etc/hixlep) and the Ascend
    # driver tree are bind-mounted read-only in Docker Env mode.
    expected_paths = {
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
        cdi_ascend._HIXLEP_PATH,
        cdi_ascend._ASCEND_DRIVER_PATH,
    }
    mounts = {m["Target"]: m for m in opts.get("mounts", [])}
    assert set(mounts) == expected_paths
    for path in expected_paths:
        assert mounts[path]["Type"] == "bind"
        assert mounts[path]["Source"] == path
        assert mounts[path]["ReadOnly"] is True


def test_docker_env_driver_mount_applies_to_all_ascend_generations_only(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    _populate_all_a5_host_paths(host_root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    # Non-A5 Ascend gets /usr/local/Ascend/driver RO only, never A5 mounts.
    for arch in ("Ascend910B4", "Ascend910C"):
        opts = _create_docker_container(
            _ascend_materials(arch),
            _container({"huawei.com/devices": "0"}),
            monkeypatch,
        )
        mounts = {m["Target"]: m for m in opts.get("mounts", [])}
        assert set(mounts) == {cdi_ascend._ASCEND_DRIVER_PATH}
        assert mounts[cdi_ascend._ASCEND_DRIVER_PATH]["Type"] == "bind"
        assert mounts[cdi_ascend._ASCEND_DRIVER_PATH]["Source"] == (
            cdi_ascend._ASCEND_DRIVER_PATH
        )
        assert mounts[cdi_ascend._ASCEND_DRIVER_PATH]["ReadOnly"] is True

    # Non-Ascend gets no Ascend host mounts at all.
    nvidia_opts = _create_docker_container(
        _nvidia_materials(),
        _container({"nvidia.com/devices": "0"}),
        monkeypatch,
    )
    assert nvidia_opts.get("mounts", []) == []

    # Docker CDI skips Env-only host bind mounts (CDI spec owns them).
    cdi_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
        policy="CDI",
    )
    assert cdi_opts.get("mounts", []) == []

    # Symlinked /usr/local/Ascend/driver is skipped cleanly without failing.
    driver_dir = host_root / "usr" / "local" / "Ascend" / "driver"
    driver_dir.rmdir()
    real_driver = host_root / "usr" / "local" / "Ascend" / "driver-real"
    real_driver.mkdir()
    driver_dir.symlink_to("driver-real")

    symlink_opts = _create_docker_container(
        _ascend_materials("Ascend910B4"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
    )
    assert symlink_opts.get("mounts", []) == []


def test_docker_env_a5_skips_when_host_root_unavailable(tmp_path, monkeypatch):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT",
        str(tmp_path / "missing"),
    )

    opts = _create_docker_container(
        _ascend_materials("Ascend950DT"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
    )

    assert opts.get("mounts", []) == []


def test_docker_env_non_a5_and_other_vendors_skip_conditional_mounts(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    (host_root / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "2.0"}',
        encoding="utf-8",
    )
    (host_root / "lib").mkdir()
    (host_root / "lib" / "route.conf").write_text("route\n", encoding="utf-8")
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    for materials, res in (
        (_ascend_materials("Ascend910B4"), {"huawei.com/devices": "0"}),
        (_ascend_materials("Ascend910C"), {"huawei.com/devices": "0"}),
        (_nvidia_materials(), {"nvidia.com/devices": "0"}),
    ):
        opts = _create_docker_container(
            materials,
            _container(res),
            monkeypatch,
        )
        assert opts.get("mounts", []) == []


def test_docker_env_a5_deduplicates_explicit_and_mirrored_targets(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    (host_root / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "2.0"}',
        encoding="utf-8",
    )
    (host_root / "lib").mkdir()
    (host_root / "lib" / "route.conf").write_text("route\n", encoding="utf-8")
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    container = _container(
        {"huawei.com/devices": "0"},
        mounts=[
            ContainerMount(
                path="/lib//route.conf",
                mode=ContainerMountModeEnum.RWX,
            ),
        ],
        files=[
            ContainerFile(
                path="/etc/hccl_rootinfo.json/",
                content=None,
                mode=0o644,
            ),
        ],
    )

    opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        container,
        monkeypatch,
    )

    targets = [m["Target"] for m in opts.get("mounts", [])]
    assert targets == ["/etc/hccl_rootinfo.json/", "/lib//route.conf"]

    # Also verify deduplication against mirrored mounts.
    def _mirror(create_options):
        mounts = create_options.get("mounts") or []
        mounts.append(
            {
                "Type": "bind",
                "Source": "/custom/ranktable.json",
                "Target": "/etc/hccl_rootinfo.json",
                "ReadOnly": True,
            },
        )
        create_options["mounts"] = mounts
        return create_options

    mirrored_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
        mutate_create_options=_mirror,
    )
    mirrored_mounts = {m["Target"]: m for m in mirrored_opts.get("mounts", [])}
    assert set(mirrored_mounts) == {
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
    }
    assert mirrored_mounts[cdi_ascend._HCCL_RANKTABLE_PATH]["Source"] == (
        "/custom/ranktable.json"
    )

    # Also verify inline-content ContainerFiles exclude automatic host binds.
    inline_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container(
            {"huawei.com/devices": "0"},
            files=[
                ContainerFile(
                    path="/etc/hccl_rootinfo.json",
                    content='{"version": "2.0"}',
                ),
                ContainerFile(
                    path="lib//route.conf",
                    content="inline-route\n",
                ),
            ],
        ),
        monkeypatch,
    )
    assert inline_opts.get("mounts", []) == []


def test_docker_env_a5_and_driver_overlap_suppression(tmp_path, monkeypatch):
    host_root = _make_host_root(tmp_path)
    _populate_all_a5_host_paths(host_root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    # Ancestor mount /etc suppresses /etc/hccl_rootinfo.json and /etc/hixlep,
    # while /lib/route.conf and /usr/local/Ascend/driver are still mounted.
    ancestor_etc_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container(
            {"huawei.com/devices": "0"},
            mounts=[ContainerMount(path="/etc", mode=ContainerMountModeEnum.ROX)],
        ),
        monkeypatch,
    )
    assert {m["Target"] for m in ancestor_etc_opts.get("mounts", [])} == {
        "/etc",
        cdi_ascend._ROUTE_CONF_PATH,
        cdi_ascend._ASCEND_DRIVER_PATH,
    }

    # Ancestor mount /usr/local/Ascend suppresses /usr/local/Ascend/driver.
    ancestor_driver_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container(
            {"huawei.com/devices": "0"},
            mounts=[
                ContainerMount(
                    path="/usr/local/Ascend",
                    mode=ContainerMountModeEnum.ROX,
                ),
            ],
        ),
        monkeypatch,
    )
    assert {m["Target"] for m in ancestor_driver_opts.get("mounts", [])} == {
        "/usr/local/Ascend",
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
        cdi_ascend._HIXLEP_PATH,
    }

    # Root mount "/" suppresses all conditional and driver mounts.
    root_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container(
            {"huawei.com/devices": "0"},
            mounts=[ContainerMount(path="/", mode=ContainerMountModeEnum.ROX)],
        ),
        monkeypatch,
    )
    assert [m["Target"] for m in root_opts.get("mounts", [])] == ["/"]

    # Descendant mounts suppress parent mounts (/etc/hixlep and driver), while
    # sibling prefixes (/etc/hixlep2, /usr/local/Ascend/driver2) do NOT suppress.
    descendant_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container(
            {"huawei.com/devices": "0"},
            mounts=[
                ContainerMount(
                    path="/etc/hixlep/ub_endpoint_npu_0.json",
                    mode=ContainerMountModeEnum.ROX,
                ),
                ContainerMount(
                    path="/usr/local/Ascend/driver/lib64",
                    mode=ContainerMountModeEnum.ROX,
                ),
            ],
        ),
        monkeypatch,
    )
    assert {m["Target"] for m in descendant_opts.get("mounts", [])} == {
        "/etc/hixlep/ub_endpoint_npu_0.json",
        "/usr/local/Ascend/driver/lib64",
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
    }

    sibling_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container(
            {"huawei.com/devices": "0"},
            mounts=[
                ContainerMount(path="/etc/hixlep2", mode=ContainerMountModeEnum.ROX),
                ContainerMount(
                    path="/usr/local/Ascend/driver2",
                    mode=ContainerMountModeEnum.ROX,
                ),
            ],
        ),
        monkeypatch,
    )
    assert {m["Target"] for m in sibling_opts.get("mounts", [])} == {
        "/etc/hixlep2",
        "/usr/local/Ascend/driver2",
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
        cdi_ascend._HIXLEP_PATH,
        cdi_ascend._ASCEND_DRIVER_PATH,
    }

    # Mirrored ancestor/descendant mounts suppress overlapping mounts.
    def _mirror_overlap(create_options):
        mounts = list(create_options.get("mounts") or [])
        mounts.extend(
            [
                {
                    "Type": "bind",
                    "Source": "/custom/hixlep-ep.json",
                    "Target": "/etc/hixlep/ub_endpoint_npu_0.json",
                    "ReadOnly": True,
                },
                {
                    "Type": "bind",
                    "Source": "/custom/ascend",
                    "Target": "/usr/local/Ascend",
                    "ReadOnly": True,
                },
            ],
        )
        create_options["mounts"] = mounts
        return create_options

    mirrored_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
        mutate_create_options=_mirror_overlap,
    )
    assert {m["Target"] for m in mirrored_opts.get("mounts", [])} == {
        "/etc/hixlep/ub_endpoint_npu_0.json",
        "/usr/local/Ascend",
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
    }

    # Inline ContainerFile descendants (absolute and relative) suppress parent mounts.
    inline_descendant_opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container(
            {"huawei.com/devices": "0"},
            files=[
                ContainerFile(
                    path="etc/hixlep/ub_endpoint_npu_0.json",
                    content="{}",
                ),
                ContainerFile(
                    path="/usr/local/Ascend/driver/topo/custom.json",
                    content="{}",
                ),
            ],
        ),
        monkeypatch,
    )
    assert {m["Target"] for m in inline_descendant_opts.get("mounts", [])} == {
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
    }


@pytest.mark.parametrize(
    "runtime, policy",
    [
        ("docker", "Env"),
        ("docker", "CDI"),
        ("podman", "CDI"),
    ],
    ids=["docker-env", "docker-cdi", "podman-cdi"],
)
def test_hccl_topo_file_path_three_tier_precedence(runtime, policy, monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    a5_materials = _ascend_materials(
        "Ascend950PR",
        hccl_topo_file_path=_DEFAULT_A5_TOPO,
    )

    def _run(materials, container, mutate=None):
        if runtime == "docker":
            return _create_docker_container(
                materials,
                container,
                monkeypatch,
                mutate_create_options=mutate,
                policy=policy,
            )
        return _create_podman_container(
            materials,
            container,
            monkeypatch,
            mutate_create_options=mutate,
        )

    # Tier 3: default A5 HCCL_TOPO_FILE_PATH injected when key is absent
    # (including integer resource values, "all", privileged, and INIT profile).
    for req, priv, prof in (
        ("0", False, ContainerProfileEnum.RUN),
        (0, False, ContainerProfileEnum.RUN),
        ("all", False, ContainerProfileEnum.RUN),
        ("0", True, ContainerProfileEnum.RUN),
        ("0", False, ContainerProfileEnum.INIT),
    ):
        opts = _run(
            a5_materials,
            _container(
                {"huawei.com/devices": req},
                privileged=priv,
                profile=prof,
            ),
        )
        assert opts["environment"]["HCCL_TOPO_FILE_PATH"] == _DEFAULT_A5_TOPO

    # Tier 2: mirrored env (both non-empty and explicit empty string "") beats default.
    for mirrored_val in ("/mirrored/topo.json", ""):

        def _mirror_env(create_options, val=mirrored_val):
            env = dict(create_options.get("environment") or {})
            env.setdefault("HCCL_TOPO_FILE_PATH", val)
            create_options["environment"] = env
            return create_options

        mirrored_opts = _run(
            a5_materials,
            _container({"huawei.com/devices": "0"}),
            mutate=_mirror_env,
        )
        assert mirrored_opts["environment"]["HCCL_TOPO_FILE_PATH"] == mirrored_val

    # Tier 1: container-declared env (both non-empty and "") beats mirrored & default.
    def _mirror_fallback(create_options):
        env = dict(create_options.get("environment") or {})
        env.setdefault("HCCL_TOPO_FILE_PATH", "/mirrored/topo.json")
        create_options["environment"] = env
        return create_options

    for user_val in ("/user/topo.json", ""):
        user_opts = _run(
            a5_materials,
            _container(
                {"huawei.com/devices": "0"},
                container_envs=[
                    ContainerEnv(name="HCCL_TOPO_FILE_PATH", value=user_val),
                ],
            ),
            mutate=_mirror_fallback,
        )
        assert user_opts["environment"]["HCCL_TOPO_FILE_PATH"] == user_val

    # Omitted on non-A5 Ascend, non-Ascend, A5 with no topo, and empty resource.
    for materials, res in (
        (
            _ascend_materials("Ascend910B4", hccl_topo_file_path=_DEFAULT_A5_TOPO),
            {"huawei.com/devices": "0"},
        ),
        (
            _ascend_materials("Ascend950PR", hccl_topo_file_path=None),
            {"huawei.com/devices": "0"},
        ),
        (_nvidia_materials(), {"nvidia.com/devices": "0"}),
        (a5_materials, {"huawei.com/devices": ""}),
        (a5_materials, {"huawei.com/devices": None}),
        (a5_materials, None),
    ):
        omitted_opts = _run(materials, _container(res))
        assert "HCCL_TOPO_FILE_PATH" not in omitted_opts["environment"]


@pytest.mark.parametrize(
    "policy, expected_calls",
    [
        ("Env", 1),
        ("env", 1),
        ("CDI", 0),
        ("cdi", 0),
    ],
)
def test_docker_cdi_suppresses_incompatible_ranktable_warning(
    policy,
    expected_calls,
    monkeypatch,
):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
        policy,
    )
    calls: list[str] = []
    monkeypatch.setattr(
        docker_deployer,
        "warn_incompatible_ascend_ranktable",
        lambda: calls.append("called"),
    )

    deployer = _deployer(DockerDeployer, {})
    monkeypatch.setattr(deployer, "is_supported", lambda: True)
    monkeypatch.setattr(deployer, "_prepare_mirrored_deployment", lambda: None)
    monkeypatch.setattr(deployer, "_create_ephemeral_volumes", lambda _w: {})
    monkeypatch.setattr(
        deployer,
        "_create_pause_container",
        lambda _w: SimpleNamespace(id="pause", status="running"),
    )
    monkeypatch.setattr(
        deployer,
        "_create_containers",
        lambda _w, _v, _p: ([], [SimpleNamespace(id="run", status="running")]),
    )
    monkeypatch.setattr(deployer, "_remove_stale_containers", lambda _n, _d: None)
    monkeypatch.setattr(
        deployer,
        "_create_unhealthy_restart_container",
        lambda _w: None,
    )
    monkeypatch.setattr(deployer, "_start_containers", lambda *_a, **_kw: None)

    plan = DockerWorkloadPlan(
        name="warn-gate",
        containers=[_container()],
    )
    deployer._create(plan)

    assert len(calls) == expected_calls


@pytest.mark.parametrize(
    "runtime, policy",
    [
        ("docker", "Env"),
        ("docker", "CDI"),
        ("podman", "CDI"),
    ],
    ids=["docker-env", "docker-cdi", "podman-cdi"],
)
def test_ascend_a5_mounts_and_topo_participate_in_spec_hash_recreation(
    runtime,
    policy,
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
        policy,
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DOCKER_CDI_SPECS_GENERATE", False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_PODMAN_CDI_SPECS_GENERATE", False)

    deployer, api = _make_deployer(runtime, monkeypatch)
    deployer._materials = _ascend_materials(
        "Ascend950PR",
        hccl_topo_file_path=_DEFAULT_A5_TOPO,
    )

    plan_cls = DockerWorkloadPlan if runtime == "docker" else PodmanWorkloadPlan

    def _plan():
        return plan_cls(
            name="a5-spec",
            containers=[_container({"huawei.com/devices": "0"})],
        )

    # First deploy creates the container with default HCCL_TOPO_FILE_PATH.
    deployer._create(_plan())
    first_run = api.store["a5-spec-run-0"]
    assert first_run.options["environment"]["HCCL_TOPO_FILE_PATH"] == _DEFAULT_A5_TOPO
    api.events.clear()

    # Second deploy with identical host mounts & topo reuses the container.
    deployer._create(_plan())
    assert api.store["a5-spec-run-0"].id == first_run.id
    assert api.events == []

    # Changing HCCL_TOPO_FILE_PATH changes the spec hash and recreates the container.
    new_topo = "/usr/local/Ascend/driver/topo/950/atlas_950_1.json"
    deployer._materials = _ascend_materials(
        "Ascend950PR",
        hccl_topo_file_path=new_topo,
    )
    deployer._create(_plan())
    second_run = api.store["a5-spec-run-0"]
    assert second_run.id != first_run.id
    assert second_run.options["environment"]["HCCL_TOPO_FILE_PATH"] == new_topo
    api.events.clear()

    # In Docker Env mode, adding /etc/hixlep & /usr/local/Ascend/driver updates
    # the spec hash and triggers recreation with the new RO mounts.
    if runtime == "docker" and policy == "Env":
        _populate_all_a5_host_paths(host_root)
        deployer._create(_plan())
        third_run = api.store["a5-spec-run-0"]
        assert third_run.id != second_run.id
        assert {m["Target"] for m in third_run.options.get("mounts", [])} == {
            cdi_ascend._HCCL_RANKTABLE_PATH,
            cdi_ascend._ROUTE_CONF_PATH,
            cdi_ascend._HIXLEP_PATH,
            cdi_ascend._ASCEND_DRIVER_PATH,
        }


def test_docker_mirrored_deployment_excludes_host_root(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host")
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_VOLUMES",
        set(),
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_ENVIRONMENTS",
        set(),
    )

    self_container = SimpleNamespace(
        short_id="worker1",
        image=SimpleNamespace(attrs={"Config": {"Env": []}}),
        attrs={
            "Config": {"Env": []},
            "HostConfig": {"Runtime": "ascend"},
            "Mounts": [
                {
                    "Type": "bind",
                    "Source": "/",
                    "Destination": "/host",
                    "Mode": "ro",
                    "RW": False,
                },
                {
                    "Type": "bind",
                    "Source": "/var/run/docker.sock",
                    "Destination": "/var/run/docker.sock",
                    "Mode": "",
                    "RW": True,
                },
                {
                    "Type": "bind",
                    "Source": "/var/lib/gpustack",
                    "Destination": "/var/lib/gpustack",
                    "Mode": "",
                    "RW": True,
                },
            ],
        },
    )

    deployer = _deployer(DockerDeployer, {})
    deployer._mutate_create_options = None
    deployer._find_self_container = lambda: self_container
    deployer._prepare_mirrored_deployment()

    mutated = deployer._mutate_create_options({"name": "workload-run-0"})
    targets = [m["Target"] for m in mutated.get("mounts", [])]
    assert targets == ["/var/lib/gpustack"]


def test_podman_mirrored_deployment_excludes_host_root(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host")
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_VOLUMES",
        set(),
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_ENVIRONMENTS",
        set(),
    )

    self_container = SimpleNamespace(
        short_id="worker1",
        image=SimpleNamespace(attrs={"Config": {"Env": []}}),
        attrs={
            "Config": {"Env": []},
            "HostConfig": {},
            "Mounts": [
                {
                    "Type": "bind",
                    "Source": "/",
                    "Destination": "/host/",
                    "Mode": "ro",
                    "RW": False,
                },
                {
                    "Type": "bind",
                    "Source": "/run/podman/podman.sock",
                    "Destination": "/run/podman/podman.sock",
                    "Mode": "",
                    "RW": True,
                },
                {
                    "Type": "bind",
                    "Source": "/var/lib/gpustack",
                    "Destination": "/var/lib/gpustack",
                    "Mode": "",
                    "RW": True,
                },
            ],
        },
    )

    deployer = _deployer(PodmanDeployer, {})
    deployer._mutate_create_options = None
    deployer._find_self_container = lambda: self_container
    deployer._prepare_mirrored_deployment()

    mutated = deployer._mutate_create_options({"name": "workload-run-0"})
    targets = [m["target"] for m in mutated.get("mounts", [])]
    assert targets == ["/var/lib/gpustack"]


def test_kubernetes_mirrored_deployment_excludes_host_root(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host")
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_VOLUMES",
        set(),
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_ENVIRONMENTS",
        set(),
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE", "default")

    self_pod = kubernetes.client.V1Pod(
        metadata=kubernetes.client.V1ObjectMeta(name="worker", namespace="default"),
        spec=kubernetes.client.V1PodSpec(
            containers=[
                kubernetes.client.V1Container(
                    name="default",
                    image="gpustack/gpustack:latest",
                    volume_mounts=[
                        kubernetes.client.V1VolumeMount(
                            name="host-root",
                            mount_path="/host",
                            read_only=True,
                        ),
                        kubernetes.client.V1VolumeMount(
                            name="data",
                            mount_path="/var/lib/gpustack",
                        ),
                    ],
                ),
            ],
            volumes=[
                kubernetes.client.V1Volume(
                    name="host-root",
                    host_path=kubernetes.client.V1HostPathVolumeSource(path="/"),
                ),
                kubernetes.client.V1Volume(
                    name="data",
                    host_path=kubernetes.client.V1HostPathVolumeSource(
                        path="/var/lib/gpustack",
                    ),
                ),
            ],
        ),
    )

    deployer = _deployer(KubernetesDeployer, {})
    deployer._client = None
    deployer._node_name = "node-1"
    deployer._image_pull_secret = None
    deployer._mutate_create_pod = None
    deployer._find_self_pod = lambda: self_pod
    deployer._prepare_mirrored_deployment()

    target_pod = kubernetes.client.V1Pod(
        metadata=kubernetes.client.V1ObjectMeta(name="workload", namespace="default"),
        spec=kubernetes.client.V1PodSpec(
            containers=[
                kubernetes.client.V1Container(
                    name="default",
                    image="gpustack/runner:latest",
                ),
            ],
            volumes=[],
        ),
    )
    mutated = deployer._mutate_create_pod(target_pod)
    mount_paths = [
        m.mount_path for m in (mutated.spec.containers[0].volume_mounts or [])
    ]
    volume_names = [v.name for v in (mutated.spec.volumes or [])]
    assert mount_paths == ["/var/lib/gpustack"]
    assert volume_names == ["data"]
