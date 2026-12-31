# ruff: noqa: SLF001

from __future__ import annotations as __future_annotations__

from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import kubernetes.client
import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer import (
    Container,
    ContainerEnv,
    ContainerExecution,
    ContainerFile,
    ContainerMount,
    ContainerMountModeEnum,
    ContainerProfileEnum,
    ContainerResources,
    KubernetesDeployer,
    KubernetesResourceInjectionPolicyEnum,
    KubernetesWorkloadPlan,
    create_workload,
)
from gpustack_runtime.deployer.__types__ import Deployer, DevicesMaterial
from gpustack_runtime.deployer.__utils__ import fnv1a_32_hex
from gpustack_runtime.deployer.cdi import ascend as cdi_ascend
from gpustack_runtime.deployer.kubernetes import equal_pods
from gpustack_runtime.detector import Device, ManufacturerEnum

if TYPE_CHECKING:
    from pathlib import Path

_TOPO_SERVER_8P = "/usr/local/Ascend/driver/topo/950/atlas_850_1.json"


def _make_host_root(
    tmp_path: Path,
    *,
    ranktable_version: str | None = "2.0",
    with_route_conf: bool = True,
    merged_usr_lib: bool = True,
    with_hixlep: bool = True,
    with_driver: bool = True,
) -> Path:
    root = tmp_path / "host"
    for marker in ("etc", "proc", "usr"):
        (root / marker).mkdir(parents=True, exist_ok=True)
    if ranktable_version is not None:
        (root / "etc" / "hccl_rootinfo.json").write_text(
            f'{{"version": "{ranktable_version}"}}',
            encoding="utf-8",
        )
    if with_route_conf:
        if merged_usr_lib:
            (root / "usr" / "lib").mkdir(parents=True, exist_ok=True)
            (root / "usr" / "lib" / "route.conf").write_text(
                "route\n",
                encoding="utf-8",
            )
            (root / "lib").symlink_to("/usr/lib")
        else:
            (root / "lib").mkdir(parents=True, exist_ok=True)
            (root / "lib" / "route.conf").write_text("route\n", encoding="utf-8")
    if with_hixlep:
        (root / "etc" / "hixlep").mkdir(parents=True, exist_ok=True)
    if with_driver:
        (root / "usr" / "local" / "Ascend" / "driver").mkdir(
            parents=True,
            exist_ok=True,
        )
    return root


def _ascend_materials(
    arch_families: dict[str, str] | None = None,
    *,
    runtime_values: dict[str, str] | None = None,
    hccl_topo_file_path: str | None = _TOPO_SERVER_8P,
) -> dict[str, DevicesMaterial]:
    families = arch_families or {"0": "Ascend950PR", "1": "Ascend950PR"}
    rvals = runtime_values or {k: k for k in families}
    return {
        "ASCEND_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.ASCEND,
            runtime_env="ASCEND_VISIBLE_DEVICES",
            backend_env=["ASCEND_RT_VISIBLE_DEVICES", "NPU_VISIBLE_DEVICES"],
            cdi="huawei.com/npu",
            runtime_values=rvals,
            backend_values={
                "ASCEND_RT_VISIBLE_DEVICES": {k: k for k in families},
                "NPU_VISIBLE_DEVICES": {k: k for k in families},
            },
            arch_families=families,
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


def _make_container(
    name: str = "default",
    resources: dict | None = None,
    *,
    profile: ContainerProfileEnum = ContainerProfileEnum.RUN,
    privileged: bool = False,
    container_envs: list[ContainerEnv] | None = None,
    mounts: list[ContainerMount] | None = None,
    files: list[ContainerFile] | None = None,
) -> Container:
    res = None
    if resources is not None:
        res = ContainerResources()
        res.update(resources)
    return Container(
        name=name,
        image="gpustack/runner:latest",
        profile=profile,
        execution=ContainerExecution(privileged=privileged),
        envs=container_envs,
        resources=res,
        mounts=mounts,
        files=files,
    )


def _deploy_pod(
    monkeypatch,
    *,
    materials: dict[str, DevicesMaterial],
    containers: list[Container],
    policy: KubernetesResourceInjectionPolicyEnum | str = (
        KubernetesResourceInjectionPolicyEnum.ENV
    ),
    node_allocatable: dict[str, str] | None = None,
    mutate_create_pod=None,
    name: str = "a5-workload",
) -> kubernetes.client.V1Pod:
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_CORRECT_RUNNER_IMAGE", False)
    deployer = object.__new__(KubernetesDeployer)
    Deployer.__init__(deployer, "kubernetes")
    deployer._client = None
    deployer._node_name = "node-a5"
    deployer._image_pull_secret = None
    deployer._runtime_uuid_values_allowed = None
    deployer._materials = materials
    deployer._mutate_create_pod = (
        mutate_create_pod if mutate_create_pod is not None else (lambda pod: pod)
    )
    deployer._resource_injection_policy = None
    deployer._probed_node_allocatable = object()

    core = MagicMock()
    core.list_node.return_value = kubernetes.client.V1NodeList(
        items=[
            kubernetes.client.V1Node(
                metadata=kubernetes.client.V1ObjectMeta(name="node-a5"),
                status=kubernetes.client.V1NodeStatus(
                    allocatable=node_allocatable or {},
                ),
            ),
        ],
    )
    core.read_namespaced_pod.side_effect = kubernetes.client.ApiException(status=404)
    core.read_namespaced_config_map.side_effect = kubernetes.client.ApiException(
        status=404,
    )
    created: list[kubernetes.client.V1Pod] = []

    def _create_pod(namespace, body):
        assert namespace == "default"
        created.append(body)
        return body

    core.create_namespaced_pod.side_effect = _create_pod
    monkeypatch.setattr(kubernetes.client, "CoreV1Api", lambda _client: core)
    monkeypatch.setattr(kubernetes.client, "NodeV1Api", lambda _client: MagicMock())

    workload = KubernetesWorkloadPlan(
        name=name,
        namespace="default",
        resource_injection_policy=policy,
        containers=containers,
    )
    workload.validate_and_default()
    ephemeral_mapping = deployer._create_ephemeral_configmaps(workload)
    deployer._create_pod(workload, ephemeral_mapping)
    return created[0]


def _env_map(
    container: kubernetes.client.V1Container,
) -> dict[str, kubernetes.client.V1EnvVar]:
    return {e.name: e for e in (container.env or [])}


def _mount_map(
    container: kubernetes.client.V1Container,
) -> dict[str, kubernetes.client.V1VolumeMount]:
    return {m.mount_path: m for m in (container.volume_mounts or [])}


def _volume_map(
    pod: kubernetes.client.V1Pod,
) -> dict[str, kubernetes.client.V1Volume]:
    return {v.name: v for v in (pod.spec.volumes or [])}


@pytest.mark.parametrize(
    "resource_key, requested, privileged",
    [
        ("huawei.com/devices", "0", False),
        ("huawei.com/devices", "0,1", False),
        ("huawei.com/devices", "all", False),
        ("huawei.com/devices", 0, False),
        ("huawei.com/devices", "0", True),
        ("gpustack.ai/devices", "0", False),
        ("gpustack.ai/devices", 0, False),
    ],
)
def test_k8s_env_a5_mounts_driver_and_conditional_paths_and_sets_hccl_topo(
    tmp_path,
    monkeypatch,
    resource_key,
    requested,
    privileged,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    cdi_ascend.warn_incompatible_ranktable.cache_clear()

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(runtime_values={"0": "4", "1": "5"}),
        containers=[
            _make_container(
                resources={resource_key: requested},
                privileged=privileged,
            ),
        ],
    )

    container = pod.spec.containers[0]
    mounts = _mount_map(container)
    expected_types = {
        "/usr/local/Ascend/driver": "Directory",
        "/etc/hccl_rootinfo.json": "File",
        "/lib/route.conf": "File",
        "/etc/hixlep": "Directory",
    }
    assert set(mounts) == set(expected_types)

    volumes = _volume_map(pod)
    for path, expected_type in expected_types.items():
        expected_vol_name = f"ascend-host-{fnv1a_32_hex(path)}"
        vm = mounts[path]
        assert vm.name == expected_vol_name
        assert vm.read_only is True
        vol = volumes[expected_vol_name]
        assert vol.host_path is not None
        assert vol.host_path.path == path
        assert vol.host_path.type == expected_type
        assert "OrCreate" not in vol.host_path.type

    env_vars = _env_map(container)
    assert env_vars["HCCL_TOPO_FILE_PATH"].value == _TOPO_SERVER_8P
    assert "ASCEND_VISIBLE_DEVICES" in env_vars
    if requested in ("0", 0) and not privileged:
        assert env_vars["ASCEND_VISIBLE_DEVICES"].value == "4"


def test_k8s_env_a5_skips_mounts_when_host_root_disabled_or_missing(
    tmp_path,
    monkeypatch,
):
    for host_root in ("", str(tmp_path / "missing")):
        monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", host_root)
        pod = _deploy_pod(
            monkeypatch,
            materials=_ascend_materials(),
            containers=[_make_container(resources={"huawei.com/devices": "0"})],
        )

        assert pod.spec.volumes is None
        assert pod.spec.containers[0].volume_mounts is None
        assert (
            _env_map(pod.spec.containers[0])["HCCL_TOPO_FILE_PATH"].value
            == _TOPO_SERVER_8P
        )


def test_k8s_env_a5_skips_invalid_host_entries_and_mounts_valid_ones(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(
        tmp_path,
        ranktable_version="1.0",
        with_route_conf=True,
        with_hixlep=False,
        with_driver=False,
    )
    # Symlinked /etc/hixlep and /usr/local/Ascend/driver must be rejected.
    real_dir = host_root / "etc" / "hixlep_real"
    real_dir.mkdir()
    (host_root / "etc" / "hixlep").symlink_to(real_dir)
    real_drv = host_root / "usr" / "local" / "Ascend" / "driver_real"
    real_drv.mkdir(parents=True)
    (host_root / "usr" / "local" / "Ascend" / "driver").symlink_to(real_drv)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    cdi_ascend.warn_incompatible_ranktable.cache_clear()
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.warn_incompatible_ascend_ranktable",
        MagicMock(),
    )

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[_make_container(resources={"huawei.com/devices": "0"})],
    )

    mounts = _mount_map(pod.spec.containers[0])
    assert set(mounts) == {"/lib/route.conf"}
    assert set(_volume_map(pod)) == {
        f"ascend-host-{fnv1a_32_hex('/lib/route.conf')}",
    }


def test_k8s_env_non_a5_ascend_mounts_driver_only_and_skips_a5_extras(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    warn_mock = MagicMock()
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.warn_incompatible_ascend_ranktable",
        warn_mock,
    )

    for family in ("Ascend910B4", "Ascend910C", "Ascend310P3"):
        pod = _deploy_pod(
            monkeypatch,
            materials=_ascend_materials(
                arch_families={"0": family},
                hccl_topo_file_path=None,
            ),
            containers=[_make_container(resources={"huawei.com/devices": "0"})],
        )

        mounts = _mount_map(pod.spec.containers[0])
        assert set(mounts) == {"/usr/local/Ascend/driver"}
        assert mounts["/usr/local/Ascend/driver"].read_only is True
        vol = _volume_map(pod)[
            f"ascend-host-{fnv1a_32_hex('/usr/local/Ascend/driver')}"
        ]
        assert vol.host_path.type == "Directory"
        assert "HCCL_TOPO_FILE_PATH" not in _env_map(pod.spec.containers[0])
        assert warn_mock.call_count == 0


def test_k8s_env_non_ascend_vendor_skips_all_ascend_injections(tmp_path, monkeypatch):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    warn_mock = MagicMock()
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.warn_incompatible_ascend_ranktable",
        warn_mock,
    )

    pod = _deploy_pod(
        monkeypatch,
        materials=_nvidia_materials(),
        containers=[_make_container(resources={"nvidia.com/devices": "0"})],
    )

    assert pod.spec.volumes is None
    assert pod.spec.containers[0].volume_mounts is None
    assert "HCCL_TOPO_FILE_PATH" not in _env_map(pod.spec.containers[0])
    assert warn_mock.call_count == 0


@pytest.mark.parametrize(
    "policy, allocatable",
    [
        (KubernetesResourceInjectionPolicyEnum.KDP, {}),
        (
            KubernetesResourceInjectionPolicyEnum.AUTO,
            {"huawei.com/npu.shared": "2"},
        ),
    ],
)
def test_k8s_kdp_and_auto_kdp_skip_mounts_topo_and_warning(
    tmp_path,
    monkeypatch,
    policy,
    allocatable,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    warn_mock = MagicMock()
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.warn_incompatible_ascend_ranktable",
        warn_mock,
    )

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[_make_container(resources={"huawei.com/devices": 0})],
        policy=policy,
        node_allocatable=allocatable,
    )

    container = pod.spec.containers[0]
    assert pod.spec.volumes is None
    assert container.volume_mounts is None
    assert "HCCL_TOPO_FILE_PATH" not in _env_map(container)
    assert container.resources.requests == {"huawei.com/npu.shared": "1"}
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-index"] == "0"
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == "0"
    )
    assert warn_mock.call_count == 0


def test_k8s_auto_resolving_to_env_injects_a5_mounts_and_topo(tmp_path, monkeypatch):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[_make_container(resources={"huawei.com/devices": "0"})],
        policy=KubernetesResourceInjectionPolicyEnum.AUTO,
        node_allocatable={"cpu": "8"},
    )

    container = pod.spec.containers[0]
    assert set(_mount_map(container)) == {
        "/usr/local/Ascend/driver",
        "/etc/hccl_rootinfo.json",
        "/lib/route.conf",
        "/etc/hixlep",
    }
    assert _env_map(container)["HCCL_TOPO_FILE_PATH"].value == _TOPO_SERVER_8P


@pytest.mark.parametrize("kdp_key", ["huawei.com/npu", "huawei.com/npu.sliced"])
def test_k8s_env_direct_kdp_key_skips_mounts_topo_and_warning(
    tmp_path,
    monkeypatch,
    kdp_key,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    warn_mock = MagicMock()
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.warn_incompatible_ascend_ranktable",
        warn_mock,
    )

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[_make_container(resources={kdp_key: "1"})],
        policy=KubernetesResourceInjectionPolicyEnum.ENV,
    )

    container = pod.spec.containers[0]
    assert pod.spec.volumes is None
    assert container.volume_mounts is None
    assert "HCCL_TOPO_FILE_PATH" not in _env_map(container)
    assert container.resources.requests == {kdp_key: "1"}
    # host_pid derivation remains enabled for direct KDP A5 requests.
    assert pod.spec.host_pid is True
    assert warn_mock.call_count == 0


def test_k8s_env_multi_container_init_run_sidecar_and_volume_isolation(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    init_a5 = _make_container(
        name="init-a5",
        profile=ContainerProfileEnum.INIT,
        resources={"huawei.com/devices": "0"},
    )
    run_custom = _make_container(
        name="run-custom",
        resources={"huawei.com/devices": "0"},
        files=[
            ContainerFile(
                path="/etc/hccl_rootinfo.json",
                content='{"version": "2.0", "custom": true}',
                mode=0o644,
            ),
        ],
        mounts=[
            ContainerMount(
                path="/etc/hixlep",
                mode=ContainerMountModeEnum.RWX,
            ),
        ],
    )
    run_default = _make_container(
        name="run-default",
        resources={"huawei.com/devices": "1"},
    )
    run_sidecar = _make_container(
        name="sidecar",
        resources={"cpu": "1", "memory": "512Mi"},
    )

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[init_a5, run_custom, run_default, run_sidecar],
    )

    # INIT container requesting A5 receives all 4 mounts + default topo env.
    init_c = pod.spec.init_containers[0]
    assert init_c.name == "init-a5"
    assert set(_mount_map(init_c)) == {
        "/usr/local/Ascend/driver",
        "/etc/hccl_rootinfo.json",
        "/lib/route.conf",
        "/etc/hixlep",
    }
    assert _env_map(init_c)["HCCL_TOPO_FILE_PATH"].value == _TOPO_SERVER_8P

    run_by_name = {c.name: c for c in pod.spec.containers}

    # run-custom keeps its ConfigMap ranktable and RW hostPath /etc/hixlep,
    # while still receiving non-overlapping driver and /lib/route.conf.
    custom_mounts = _mount_map(run_by_name["run-custom"])
    assert set(custom_mounts) == {
        "/etc/hccl_rootinfo.json",
        "/etc/hixlep",
        "/usr/local/Ascend/driver",
        "/lib/route.conf",
    }
    assert custom_mounts["/etc/hccl_rootinfo.json"].name.startswith("f-")
    assert custom_mounts["/etc/hixlep"].name == f"m-{fnv1a_32_hex('/etc/hixlep')}"
    assert custom_mounts["/etc/hixlep"].read_only is None
    assert (
        custom_mounts["/usr/local/Ascend/driver"].name
        == f"ascend-host-{fnv1a_32_hex('/usr/local/Ascend/driver')}"
    )
    assert custom_mounts["/usr/local/Ascend/driver"].read_only is True
    assert (
        custom_mounts["/lib/route.conf"].name
        == f"ascend-host-{fnv1a_32_hex('/lib/route.conf')}"
    )
    assert custom_mounts["/lib/route.conf"].read_only is True
    assert (
        _env_map(run_by_name["run-custom"])["HCCL_TOPO_FILE_PATH"].value
        == _TOPO_SERVER_8P
    )

    # run-default receives all 4 RO ascend-host-* mounts without colliding
    # with run-custom's ConfigMap or RW DirectoryOrCreate volumes.
    default_mounts = _mount_map(run_by_name["run-default"])
    assert set(default_mounts) == {
        "/usr/local/Ascend/driver",
        "/etc/hccl_rootinfo.json",
        "/lib/route.conf",
        "/etc/hixlep",
    }
    for path, vm in default_mounts.items():
        assert vm.name == f"ascend-host-{fnv1a_32_hex(path)}"
        assert vm.read_only is True
    assert (
        _env_map(run_by_name["run-default"])["HCCL_TOPO_FILE_PATH"].value
        == _TOPO_SERVER_8P
    )

    # Non-Ascend sidecar receives neither Ascend mounts nor HCCL_TOPO_FILE_PATH.
    assert run_by_name["sidecar"].volume_mounts is None
    assert "HCCL_TOPO_FILE_PATH" not in _env_map(run_by_name["sidecar"])

    # Pod volumes contain distinct ConfigMap, RW hostPath, and RO ascend-host-* volumes.
    volumes = _volume_map(pod)
    assert volumes[custom_mounts["/etc/hccl_rootinfo.json"].name].config_map is not None
    assert (
        volumes[custom_mounts["/etc/hixlep"].name].host_path.type == "DirectoryOrCreate"
    )
    assert (
        volumes[f"ascend-host-{fnv1a_32_hex('/etc/hixlep')}"].host_path.type
        == "Directory"
    )
    assert (
        volumes[f"ascend-host-{fnv1a_32_hex('/etc/hccl_rootinfo.json')}"].host_path.type
        == "File"
    )


def test_k8s_env_mixed_a2_and_a5_containers_track_per_container(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    materials = _ascend_materials(
        arch_families={"0": "Ascend910B1", "1": "Ascend950PR"},
        runtime_values={"0": "0", "1": "1"},
    )
    pod = _deploy_pod(
        monkeypatch,
        materials=materials,
        containers=[
            _make_container(name="a2-worker", resources={"huawei.com/devices": "0"}),
            _make_container(name="a5-worker", resources={"huawei.com/devices": "1"}),
            _make_container(
                name="priv-worker",
                resources={"huawei.com/devices": "0"},
                privileged=True,
            ),
        ],
    )

    by_name = {c.name: c for c in pod.spec.containers}
    assert set(_mount_map(by_name["a2-worker"])) == {"/usr/local/Ascend/driver"}
    assert "HCCL_TOPO_FILE_PATH" not in _env_map(by_name["a2-worker"])

    expected_a5 = {
        "/usr/local/Ascend/driver",
        "/etc/hccl_rootinfo.json",
        "/lib/route.conf",
        "/etc/hixlep",
    }
    assert set(_mount_map(by_name["a5-worker"])) == expected_a5
    assert (
        _env_map(by_name["a5-worker"])["HCCL_TOPO_FILE_PATH"].value == _TOPO_SERVER_8P
    )
    # Privileged container exposes all devices, so it sees A5 too.
    assert set(_mount_map(by_name["priv-worker"])) == expected_a5
    assert (
        _env_map(by_name["priv-worker"])["HCCL_TOPO_FILE_PATH"].value == _TOPO_SERVER_8P
    )


def test_k8s_env_overlap_suppression_ancestor_descendant_sibling_and_no_orphan_volumes(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[
            _make_container(
                resources={"huawei.com/devices": "0"},
                mounts=[
                    # Ancestor of /etc/hccl_rootinfo.json and /etc/hixlep -> suppresses both.
                    ContainerMount(path="/etc", mode=ContainerMountModeEnum.ROX),
                    # Descendant of /usr/local/Ascend/driver -> suppresses driver mount.
                    ContainerMount(
                        path="/usr/local/Ascend/driver/lib64",
                        mode=ContainerMountModeEnum.ROX,
                    ),
                    # Sibling of /lib/route.conf -> must NOT suppress /lib/route.conf.
                    ContainerMount(
                        path="/lib/route.conf2",
                        mode=ContainerMountModeEnum.ROX,
                    ),
                ],
            ),
        ],
    )

    mounts = _mount_map(pod.spec.containers[0])
    assert "/lib/route.conf" in mounts
    assert "/etc/hccl_rootinfo.json" not in mounts
    assert "/etc/hixlep" not in mounts
    assert "/usr/local/Ascend/driver" not in mounts

    # Only mounted ascend-host-* volumes are added to pod.spec.volumes (no orphans).
    ascend_volumes = [
        v.name for v in (pod.spec.volumes or []) if v.name.startswith("ascend-host-")
    ]
    assert ascend_volumes == [f"ascend-host-{fnv1a_32_hex('/lib/route.conf')}"]


def test_k8s_env_sibling_hixlep2_does_not_suppress_hixlep_and_mirrored_mount_yields(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    def _mirror(pod: kubernetes.client.V1Pod) -> kubernetes.client.V1Pod:
        pod.spec.volumes = pod.spec.volumes or []
        pod.spec.volumes.extend(
            [
                kubernetes.client.V1Volume(
                    name="mirrored-driver-parent",
                    host_path=kubernetes.client.V1HostPathVolumeSource(
                        path="/usr/local/Ascend",
                    ),
                ),
                kubernetes.client.V1Volume(
                    name="mirrored-ranktable",
                    host_path=kubernetes.client.V1HostPathVolumeSource(
                        path="/custom/hccl_rootinfo.json",
                    ),
                ),
            ],
        )
        c = pod.spec.containers[0]
        c.volume_mounts = c.volume_mounts or []
        c.volume_mounts.extend(
            [
                kubernetes.client.V1VolumeMount(
                    name="mirrored-driver-parent",
                    mount_path="/usr/local/Ascend",
                    read_only=True,
                ),
                kubernetes.client.V1VolumeMount(
                    name="mirrored-ranktable",
                    mount_path="/etc/hccl_rootinfo.json",
                    read_only=True,
                ),
            ],
        )
        return pod

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[
            _make_container(
                resources={"huawei.com/devices": "0"},
                mounts=[
                    # Sibling of /etc/hixlep must NOT suppress /etc/hixlep.
                    ContainerMount(
                        path="/etc/hixlep2",
                        mode=ContainerMountModeEnum.ROX,
                    ),
                ],
            ),
        ],
        mutate_create_pod=_mirror,
    )

    mounts = _mount_map(pod.spec.containers[0])
    assert "/usr/local/Ascend/driver" not in mounts
    assert mounts["/etc/hccl_rootinfo.json"].name == "mirrored-ranktable"
    assert "/lib/route.conf" in mounts
    assert "/etc/hixlep" in mounts
    assert mounts["/etc/hixlep"].name == f"ascend-host-{fnv1a_32_hex('/etc/hixlep')}"

    ascend_volumes = [
        v.name for v in (pod.spec.volumes or []) if v.name.startswith("ascend-host-")
    ]
    assert ascend_volumes == [
        f"ascend-host-{fnv1a_32_hex('/lib/route.conf')}",
        f"ascend-host-{fnv1a_32_hex('/etc/hixlep')}",
    ]


@pytest.mark.parametrize(
    "container_envs, mirrored_env, material_topo, expected_value, expect_value_from",
    [
        # Tier 3: default applied when absent from container and mirrored envs.
        ([], None, _TOPO_SERVER_8P, _TOPO_SERVER_8P, False),
        # Omitted when material has no topo path.
        ([], None, None, None, False),
        # Tier 2: mirrored env wins over default.
        (
            [],
            kubernetes.client.V1EnvVar(
                name="HCCL_TOPO_FILE_PATH",
                value="/mirrored/topo.json",
            ),
            _TOPO_SERVER_8P,
            "/mirrored/topo.json",
            False,
        ),
        # Tier 2: mirrored empty string "" wins over default.
        (
            [],
            kubernetes.client.V1EnvVar(name="HCCL_TOPO_FILE_PATH", value=""),
            _TOPO_SERVER_8P,
            "",
            False,
        ),
        # Tier 2: mirrored value_from (value=None) wins over default.
        (
            [],
            kubernetes.client.V1EnvVar(
                name="HCCL_TOPO_FILE_PATH",
                value_from=kubernetes.client.V1EnvVarSource(
                    config_map_key_ref=kubernetes.client.V1ConfigMapKeySelector(
                        name="topo-cm",
                        key="path",
                    ),
                ),
            ),
            _TOPO_SERVER_8P,
            None,
            True,
        ),
        # Tier 1: container-declared value wins over mirrored and default.
        (
            [ContainerEnv(name="HCCL_TOPO_FILE_PATH", value="/explicit/topo.json")],
            kubernetes.client.V1EnvVar(
                name="HCCL_TOPO_FILE_PATH",
                value="/mirrored/topo.json",
            ),
            _TOPO_SERVER_8P,
            "/explicit/topo.json",
            False,
        ),
        # Tier 1: container-declared empty string "" wins over mirrored and default.
        (
            [ContainerEnv(name="HCCL_TOPO_FILE_PATH", value="")],
            kubernetes.client.V1EnvVar(
                name="HCCL_TOPO_FILE_PATH",
                value="/mirrored/topo.json",
            ),
            _TOPO_SERVER_8P,
            "",
            False,
        ),
    ],
)
def test_k8s_env_hccl_topo_three_tier_precedence(
    tmp_path,
    monkeypatch,
    container_envs,
    mirrored_env,
    material_topo,
    expected_value,
    expect_value_from,
):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(tmp_path / "no"))

    def _mirror(pod: kubernetes.client.V1Pod) -> kubernetes.client.V1Pod:
        if mirrored_env is not None:
            c = pod.spec.containers[0]
            c.env = c.env or []
            if mirrored_env.name not in {e.name for e in c.env}:
                c.env.append(mirrored_env)
        return pod

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(hccl_topo_file_path=material_topo),
        containers=[
            _make_container(
                resources={"huawei.com/devices": "0"},
                container_envs=container_envs,
            ),
        ],
        mutate_create_pod=_mirror,
    )

    env_vars = _env_map(pod.spec.containers[0])
    if expected_value is None and not expect_value_from:
        assert "HCCL_TOPO_FILE_PATH" not in env_vars
    else:
        entry = env_vars["HCCL_TOPO_FILE_PATH"]
        assert entry.value == expected_value
        if expect_value_from:
            assert entry.value_from is not None
            assert entry.value_from.config_map_key_ref.name == "topo-cm"
        # Ensure no duplicate HCCL_TOPO_FILE_PATH entries were appended.
        matches = [
            e
            for e in (pod.spec.containers[0].env or [])
            if e.name == "HCCL_TOPO_FILE_PATH"
        ]
        assert len(matches) == 1


def test_k8s_env_a5_warns_incompatible_ranktable_once(tmp_path, monkeypatch, caplog):
    host_root = _make_host_root(tmp_path, ranktable_version="1.0")
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    a5_dev = Device(
        manufacturer=ManufacturerEnum.ASCEND,
        index=0,
        name="Ascend950PR",
        appendix={"arch_family": "Ascend950PR", "logic_id": 0, "physical_id": 0},
    )
    monkeypatch.setattr(
        cdi_ascend,
        "detect_devices",
        lambda **_kwargs: [a5_dev],
    )
    cdi_ascend.warn_incompatible_ranktable.cache_clear()

    with caplog.at_level("WARNING", logger=cdi_ascend.logger.name):
        _deploy_pod(
            monkeypatch,
            materials=_ascend_materials(),
            containers=[_make_container(resources={"huawei.com/devices": "0"})],
            name="a5-warn-1",
        )
        _deploy_pod(
            monkeypatch,
            materials=_ascend_materials(),
            containers=[
                _make_container(
                    name="init-a5",
                    profile=ContainerProfileEnum.INIT,
                    resources={"huawei.com/devices": "0"},
                ),
                _make_container(name="run-cpu", resources={"cpu": "1"}),
            ],
            name="a5-warn-2",
        )

    warnings = [r for r in caplog.records if "EI0014" in r.getMessage()]
    assert len(warnings) == 1


def test_k8s_env_a5_empty_and_none_resource_values_do_not_crash_or_mount(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    warn_mock = MagicMock()
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.warn_incompatible_ascend_ranktable",
        warn_mock,
    )

    for bad_value in ("", "   ", ",", None):
        pod = _deploy_pod(
            monkeypatch,
            materials=_ascend_materials(),
            containers=[_make_container(resources={"huawei.com/devices": bad_value})],
        )
        assert pod.spec.volumes is None
        assert pod.spec.containers[0].volume_mounts is None
        assert "HCCL_TOPO_FILE_PATH" not in _env_map(pod.spec.containers[0])
        assert warn_mock.call_count == 0


def test_k8s_env_a5_equal_pods_idempotency_and_no_recreation_on_redeploy(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))
    monkeypatch.setattr(KubernetesDeployer, "is_supported", staticmethod(lambda: True))
    monkeypatch.setattr(KubernetesDeployer, "_get_client", staticmethod(lambda: None))
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME", "node-a5")
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_ASYNC", False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_CORRECT_RUNNER_IMAGE", False)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_KUBERNETES_RESOURCE_INJECTION_POLICY",
        "Env",
    )

    devices = [
        Device(
            manufacturer=ManufacturerEnum.ASCEND,
            index=0,
            name="Ascend950PR",
            appendix={
                "arch_family": "Ascend950PR",
                "logic_id": 2,
                "physical_id": 10,
                "hccl_topo_file_path": _TOPO_SERVER_8P,
            },
        ),
        Device(
            manufacturer=ManufacturerEnum.ASCEND,
            index=1,
            name="Ascend950PR",
            appendix={
                "arch_family": "Ascend950PR",
                "logic_id": 3,
                "physical_id": 11,
                "hccl_topo_file_path": _TOPO_SERVER_8P,
            },
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        MagicMock(return_value=devices),
    )
    monkeypatch.setattr(KubernetesDeployer, "_find_self_pod", lambda _self: None)

    stored_pods: dict[str, kubernetes.client.V1Pod] = {}
    core = MagicMock()
    core.list_node.return_value = kubernetes.client.V1NodeList(
        items=[
            kubernetes.client.V1Node(
                metadata=kubernetes.client.V1ObjectMeta(name="node-a5"),
                status=kubernetes.client.V1NodeStatus(allocatable={}),
            ),
        ],
    )

    def _read_pod(name, namespace):
        assert namespace == "default"
        if name not in stored_pods:
            raise kubernetes.client.ApiException(status=404)
        return stored_pods[name]

    def _create_pod(namespace, body):
        assert namespace == "default"
        stored_pods[body.metadata.name] = body
        return body

    core.read_namespaced_pod.side_effect = _read_pod
    core.create_namespaced_pod.side_effect = _create_pod
    monkeypatch.setattr(kubernetes.client, "CoreV1Api", lambda _client: core)
    monkeypatch.setattr(kubernetes.client, "NodeV1Api", lambda _client: MagicMock())

    deployer = KubernetesDeployer()
    monkeypatch.setattr("gpustack_runtime.deployer._DEPLOYERS", [deployer])

    def _plan():
        return KubernetesWorkloadPlan(
            name="a5-idempotent",
            namespace="default",
            resource_injection_policy=KubernetesResourceInjectionPolicyEnum.ENV,
            containers=[
                _make_container(
                    name="init-worker",
                    profile=ContainerProfileEnum.INIT,
                    resources={"huawei.com/devices": "0"},
                ),
                _make_container(
                    name="run-worker",
                    resources={"huawei.com/devices": "0,1"},
                ),
                _make_container(
                    name="sidecar",
                    resources={"cpu": "1"},
                ),
            ],
        )

    create_workload(_plan())
    first_pod = stored_pods["a5-idempotent"]

    # Second deploy of the exact same plan must compare equal via equal_pods
    # and neither delete nor recreate the Pod.
    create_workload(_plan())
    assert core.create_namespaced_pod.call_count == 1
    assert core.delete_namespaced_pod.call_count == 0

    # Independent fresh build must compare equal via equal_pods as well.
    pod_a = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(runtime_values={"0": "2", "1": "3"}),
        containers=_plan().containers,
        name="a5-idempotent",
    )
    pod_b = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(runtime_values={"0": "2", "1": "3"}),
        containers=_plan().containers,
        name="a5-idempotent",
    )
    assert equal_pods(pod_a, pod_b) is True
    assert equal_pods(first_pod, pod_a) is True
    # Confirm A5 logic_id addressing end-to-end through _detect_materials.
    run_worker = next(c for c in first_pod.spec.containers if c.name == "run-worker")
    assert _env_map(run_worker)["ASCEND_VISIBLE_DEVICES"].value == "2,3"
    assert _env_map(run_worker)["HCCL_TOPO_FILE_PATH"].value == _TOPO_SERVER_8P


def test_k8s_env_relative_container_file_and_mount_suppress_overlap(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[
            _make_container(
                resources={"huawei.com/devices": "0"},
                files=[
                    ContainerFile(
                        path="etc/hixlep/ub_endpoint_npu_0.json",
                        content="{}",
                    ),
                ],
                mounts=[
                    ContainerMount(
                        path="lib/route.conf",
                        volume="custom-route",
                    ),
                ],
            ),
        ],
    )

    mount_paths = [m.mount_path for m in (pod.spec.containers[0].volume_mounts or [])]
    assert "/etc/hixlep" not in mount_paths
    assert "/lib/route.conf" not in mount_paths
    assert "/etc/hccl_rootinfo.json" in mount_paths
    assert "/usr/local/Ascend/driver" in mount_paths


def test_k8s_env_trailing_comma_all_matches_all_devices(tmp_path, monkeypatch):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(runtime_values={"0": "2", "1": "3"}),
        containers=[
            _make_container(resources={"huawei.com/devices": "all,"}),
        ],
    )

    c = pod.spec.containers[0]
    assert c.security_context is not None
    assert c.security_context.privileged is True
    env_vars = _env_map(c)
    assert env_vars["ASCEND_VISIBLE_DEVICES"].value == "2,3"
    assert env_vars["HCCL_TOPO_FILE_PATH"].value == _TOPO_SERVER_8P
    assert "ASCEND_RT_VISIBLE_DEVICES" not in env_vars


def test_k8s_env_avoids_colliding_volume_name_with_different_source(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    driver_base = f"ascend-host-{fnv1a_32_hex('/usr/local/Ascend/driver')}"
    route_base = f"ascend-host-{fnv1a_32_hex('/lib/route.conf')}"
    hixlep_base = f"ascend-host-{fnv1a_32_hex('/etc/hixlep')}"

    def _mutate(pod: kubernetes.client.V1Pod) -> kubernetes.client.V1Pod:
        pod.spec.volumes = list(pod.spec.volumes or [])
        pod.spec.volumes.extend(
            [
                # Same name as driver volume, but points to a different hostPath.
                kubernetes.client.V1Volume(
                    name=driver_base,
                    host_path=kubernetes.client.V1HostPathVolumeSource(
                        path="/custom/driver",
                        type="Directory",
                    ),
                ),
                # Same name as route volume, but points to a different type.
                kubernetes.client.V1Volume(
                    name=route_base,
                    host_path=kubernetes.client.V1HostPathVolumeSource(
                        path="/lib/route.conf",
                        type="FileOrCreate",
                    ),
                ),
                # Same name AND exact matching hostPath + type -> safe to reuse.
                kubernetes.client.V1Volume(
                    name=hixlep_base,
                    host_path=kubernetes.client.V1HostPathVolumeSource(
                        path="/etc/hixlep",
                        type="Directory",
                    ),
                ),
            ],
        )
        pod.spec.containers[0].volume_mounts = list(
            pod.spec.containers[0].volume_mounts or [],
        )
        pod.spec.containers[0].volume_mounts.extend(
            [
                kubernetes.client.V1VolumeMount(
                    name=driver_base,
                    mount_path="/custom/driver",
                ),
                kubernetes.client.V1VolumeMount(
                    name=route_base,
                    mount_path="/custom/route",
                ),
                kubernetes.client.V1VolumeMount(
                    name=hixlep_base,
                    mount_path="/custom/hixlep",
                ),
            ],
        )
        return pod

    pod = _deploy_pod(
        monkeypatch,
        materials=_ascend_materials(),
        containers=[_make_container(resources={"huawei.com/devices": "0"})],
        mutate_create_pod=_mutate,
    )

    mounts = _mount_map(pod.spec.containers[0])
    volumes = _volume_map(pod)

    # Colliding driver volume name gets a deterministic unused suffix.
    driver_mount = mounts["/usr/local/Ascend/driver"]
    assert driver_mount.name == f"{driver_base}-1"
    assert driver_mount.read_only is True
    assert volumes[driver_mount.name].host_path.path == "/usr/local/Ascend/driver"
    assert volumes[driver_mount.name].host_path.type == "Directory"
    assert volumes[driver_base].host_path.path == "/custom/driver"

    # Colliding route volume name (different hostPath type) gets a fresh suffix.
    route_mount = mounts["/lib/route.conf"]
    assert route_mount.name == f"{route_base}-1"
    assert route_mount.read_only is True
    assert volumes[route_mount.name].host_path.path == "/lib/route.conf"
    assert volumes[route_mount.name].host_path.type == "File"
    assert volumes[route_base].host_path.type == "FileOrCreate"

    # Exact matching volume is reused without duplicating.
    hixlep_mount = mounts["/etc/hixlep"]
    assert hixlep_mount.name == hixlep_base
    assert hixlep_mount.read_only is True
    assert sum(1 for v in pod.spec.volumes if v.name == hixlep_base) == 1
