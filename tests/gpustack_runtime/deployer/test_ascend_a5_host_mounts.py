# ruff: noqa: SLF001

from io import StringIO
from pathlib import Path
from types import SimpleNamespace

import docker.errors
import kubernetes.client
import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerEnv,
    ContainerExecution,
    ContainerFile,
    ContainerMount,
    ContainerMountModeEnum,
    ContainerResources,
    Deployer,
    DevicesMaterial,
)
from gpustack_runtime.deployer.cdi import ascend as cdi_ascend
from gpustack_runtime.deployer.docker import DockerDeployer, DockerWorkloadPlan
from gpustack_runtime.deployer.kubernetes import KubernetesDeployer
from gpustack_runtime.deployer.podman import PodmanDeployer
from gpustack_runtime.detector import ManufacturerEnum


def _make_host_root(tmp_path: Path) -> Path:
    root = tmp_path / "host"
    for marker in ("etc", "proc", "usr"):
        (root / marker).mkdir(parents=True)
    return root


def _ascend_materials(arch_family: str) -> dict[str, DevicesMaterial]:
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
    policy="Env",
    image_envs: list[str] | None = None,
) -> dict:
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
        policy,
    )
    created: list[dict] = []
    deployer = _deployer(DockerDeployer, materials)
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(docker.errors.NotFound, created),
    )
    image = SimpleNamespace(attrs={"Config": {"Env": image_envs}})
    deployer._get_image = lambda *_args, **_kwargs: image
    deployer._mutate_create_options = (
        mutate_create_options
        if mutate_create_options is not None
        else (lambda opts: opts)
    )

    workload = DockerWorkloadPlan(name="test", containers=[container])
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))
    return created[0]


def _container(
    resources: dict,
    *,
    privileged: bool = False,
    mounts: list[ContainerMount] | None = None,
    files: list[ContainerFile] | None = None,
) -> Container:
    res = ContainerResources()
    res.update(resources)
    return Container(
        name="default",
        image="gpustack/runner:latest",
        execution=ContainerExecution(privileged=privileged),
        resources=res,
        mounts=mounts,
        files=files,
    )


@pytest.mark.parametrize(
    "requested, privileged",
    [
        ("0", False),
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
    (host_root / "etc" / "hccl_rootinfo.json").write_text(
        '{"version": "2.0"}',
        encoding="utf-8",
    )
    (host_root / "usr" / "lib").mkdir(parents=True)
    (host_root / "usr" / "lib" / "route.conf").write_text("route\n", encoding="utf-8")
    (host_root / "lib").symlink_to("/usr/lib")
    # /etc/hixlep must never be auto-mounted by gpustack-runtime.
    (host_root / "etc" / "hixlep").mkdir()
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    opts = _create_docker_container(
        _ascend_materials("Ascend950PR"),
        _container({"huawei.com/devices": requested}, privileged=privileged),
        monkeypatch,
    )

    mounts = {m["Target"]: m for m in opts.get("mounts", [])}
    assert set(mounts) == {
        cdi_ascend._HCCL_RANKTABLE_PATH,
        cdi_ascend._ROUTE_CONF_PATH,
    }
    for path in (cdi_ascend._HCCL_RANKTABLE_PATH, cdi_ascend._ROUTE_CONF_PATH):
        assert mounts[path]["Type"] == "bind"
        assert mounts[path]["Source"] == path
        assert mounts[path]["ReadOnly"] is True
    assert "/etc/hixlep" not in mounts


def _install_ub_driver(root: Path):
    config = root / "etc/ascend-docker-runtime.d/ub_driver.list"
    config.parent.mkdir()
    config.write_text(
        "\n".join([*cdi_ascend._A5_UB_MOUNT_PATTERNS, "/usr/lib64/libnl*"]),
    )
    libs = root / "usr/lib64"
    (libs / "urma").mkdir(parents=True)
    (libs / "liburma.so.1").touch()
    (libs / "liburma.so").symlink_to("liburma.so.1")
    (libs / "libummu.so").touch()
    (libs / "libnl-route-3.so.200").touch()
    (root / "usr/bin").mkdir()
    (root / "usr/bin/urma_admin").touch()
    return config


@pytest.mark.parametrize("arch_family", ["Ascend950DT", "Ascend950PR"])
def test_docker_env_a5_uses_image_libnl(tmp_path, monkeypatch, arch_family):
    root = _make_host_root(tmp_path)
    _install_ub_driver(root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(root))

    opts = _create_docker_container(
        _ascend_materials(arch_family),
        _container({"huawei.com/devices": "0,1"}, privileged=True),
        monkeypatch,
    )

    assert opts["environment"]["ASCEND_VISIBLE_DEVICES"] == "0,1"
    assert opts["environment"]["ASCEND_UB_DRV_MOUNT"] == "False"
    mounts = opts["mounts"]
    assert {mount["Target"] for mount in mounts} == {
        "/usr/lib64/liburma.so",
        "/usr/lib64/liburma.so.1",
        "/usr/lib64/libummu.so",
        "/usr/lib64/urma",
        "/usr/bin/urma_admin",
    }
    for mount in mounts:
        assert mount["Source"] == mount["Target"]
        assert mount["ReadOnly"] is True


@pytest.mark.parametrize("source", ["image", "mirror"])
@pytest.mark.parametrize(
    "name, value",
    [
        ("ASCEND_UB_DRV_MOUNT", "True"),
        ("ASCEND_UB_DRV_MOUNT", "False"),
        ("ASCEND_RUNTIME_OPTIONS", "NODRV"),
        ("ASCEND_RUNTIME_MOUNTS", "base,ub_driver"),
        ("ASCEND_RUNTIME_MOUNTS", "base, UB_DRIVER "),
    ],
)
def test_docker_env_a5_preserves_ub_override(
    tmp_path,
    monkeypatch,
    source,
    name,
    value,
):
    root = _make_host_root(tmp_path)
    _install_ub_driver(root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(root))

    def mirror(options):
        options["environment"][name] = value
        return options

    opts = _create_docker_container(
        _ascend_materials("Ascend950DT"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
        mutate_create_options=mirror if source == "mirror" else None,
        image_envs=[f"{name}={value}"] if source == "image" else None,
    )
    expected = {"ASCEND_VISIBLE_DEVICES": "0"}
    if source == "mirror":
        expected[name] = value
    assert opts["environment"] == expected
    assert not opts.get("mounts")


def test_docker_env_a5_container_settings_override_image_defaults(
    tmp_path,
    monkeypatch,
):
    root = _make_host_root(tmp_path)
    _install_ub_driver(root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(root))
    container = _container({"huawei.com/devices": "0"})
    container.envs = [ContainerEnv(name="ASCEND_RUNTIME_MOUNTS", value="base")]

    def mirror(options):
        options["environment"]["ASCEND_RUNTIME_OPTIONS"] = ""
        return options

    opts = _create_docker_container(
        _ascend_materials("Ascend950DT"),
        container,
        monkeypatch,
        mutate_create_options=mirror,
        image_envs=[
            "ASCEND_RUNTIME_OPTIONS=NODRV",
            "ASCEND_RUNTIME_MOUNTS=base,ub_driver",
            "IMAGE_ONLY=value",
        ],
    )
    assert opts["environment"]["ASCEND_UB_DRV_MOUNT"] == "False"
    assert "IMAGE_ONLY" not in opts["environment"]
    assert opts["mounts"]


@pytest.mark.parametrize(
    "case",
    ["custom", "missing", "unsafe", "no_libnl", "tool_link"],
)
def test_docker_env_a5_leaves_unverified_ub_mounts_to_vendor(
    tmp_path,
    monkeypatch,
    case,
):
    root = _make_host_root(tmp_path)
    config = _install_ub_driver(root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(root))
    if case == "tool_link":
        tool = root / "usr/bin/urma_admin"
        tool.rename(tool.with_suffix(".real"))
        tool.symlink_to("urma_admin.real")
    elif case == "custom":
        config.write_text(config.read_text() + "\n/usr/lib64/custom_ub.so")
    elif case == "missing":
        (root / "usr/lib64/libummu.so").unlink()
    elif case == "no_libnl":
        (root / "usr/lib64/libnl-route-3.so.200").unlink()
    else:
        (root / "usr/lib64/liburma.so.2").symlink_to(
            "/etc/ascend-docker-runtime.d/ub_driver.list",
        )

    opts = _create_docker_container(
        _ascend_materials("Ascend950DT"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
    )
    assert "ASCEND_UB_DRV_MOUNT" not in opts["environment"]
    assert not opts.get("mounts")


@pytest.mark.parametrize("case", ["standard", "missing_libnl", "remapped"])
def test_docker_env_a5_mirrors_worker_ub_binds_without_host_root(
    tmp_path,
    monkeypatch,
    case,
):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT",
        str(tmp_path / "missing"),
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT", True)
    mounts = {
        "/usr/lib64/liburma.so.1": "/usr/lib64/liburma.so.1",
        "/usr/lib64/liburma.so": "/usr/lib64/liburma.so.1",
        "/usr/lib64/libummu.so": "/usr/lib64/libummu.so",
        "/usr/lib64/urma": "/usr/lib64/urma",
        "/usr/bin/urma_ping": "/usr/bin/urma_ping",
    }
    if case == "remapped":
        mounts["/usr/lib64/liburma.so"] = "/custom/path/liburma.so"
    records = [
        f"41 22 8:1 {source} {target} ro - ext4 /dev/sda1 rw"
        for target, source in mounts.items()
    ]
    if case != "missing_libnl":
        records.append(
            "42 22 8:1 /usr/lib64/libnl-3.so /usr/lib64/libnl-3.so ro - ext4 /dev/sda1 rw",
        )
    records.append("43 22 8:1 /etc/hosts /etc/hosts ro - ext4 /dev/sda1 rw")

    def open_mountinfo(path):
        assert str(path) == "/proc/self/mountinfo"
        return StringIO("\n".join(records))

    monkeypatch.setattr(Path, "open", open_mountinfo)
    opts = _create_docker_container(
        _ascend_materials("Ascend950DT"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
    )
    if case == "standard":
        assert opts["environment"]["ASCEND_UB_DRV_MOUNT"] == "False"
        assert {mount["Target"] for mount in opts["mounts"]} == set(mounts)
    else:
        assert "ASCEND_UB_DRV_MOUNT" not in opts["environment"]
        assert not opts.get("mounts")


def test_docker_cdi_a5_leaves_ub_mounts_to_spec(tmp_path, monkeypatch):
    root = _make_host_root(tmp_path)
    _install_ub_driver(root)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(root))
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DOCKER_CDI_SPECS_GENERATE", False)
    opts = _create_docker_container(
        _ascend_materials("Ascend950DT"),
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
        policy="CDI",
    )
    assert opts["device_requests"][0]["Driver"] == "cdi"
    assert "ASCEND_UB_DRV_MOUNT" not in opts["environment"]
    assert not opts.get("mounts")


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

    _install_ub_driver(host_root)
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
