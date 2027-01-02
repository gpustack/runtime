# The cases below drive the deployers' own plan-to-container conversion,
# which is where the device ordering pin becomes observable without a live
# Docker daemon, Podman socket or Kubernetes cluster.
# ruff: noqa: SLF001

from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace

import docker.errors
import kubernetes.client
import podman.errors
import pytest

from gpustack_runtime import detector, envs
from gpustack_runtime.deployer import cdi
from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerEnv,
    ContainerExecution,
    ContainerResources,
    Deployer,
    DevicesMaterial,
    OperationError,
)
from gpustack_runtime.deployer.docker import (
    DockerDeployer,
    DockerWorkloadPlan,
    _set_resource_runtime,
)
from gpustack_runtime.deployer.kubernetes import (
    KubernetesDeployer,
    KubernetesWorkloadPlan,
)
from gpustack_runtime.deployer.podman import PodmanDeployer, PodmanWorkloadPlan
from gpustack_runtime.detector import Device, ManufacturerEnum

_ORDERING_ENV = "CUDA_DEVICE_ORDER"

_NVIDIA_MATERIALS = {
    "NVIDIA_VISIBLE_DEVICES": DevicesMaterial(
        manufacturer=ManufacturerEnum.NVIDIA,
        runtime_env="NVIDIA_VISIBLE_DEVICES",
        backend_env=["CUDA_VISIBLE_DEVICES"],
        cdi="nvidia.com/gpu",
        runtime_values={"0": "0", "1": "1"},
        backend_values={"CUDA_VISIBLE_DEVICES": {"0": "0", "1": "1"}},
    ),
}
_SINGLE_NVIDIA_MATERIALS = {
    "NVIDIA_VISIBLE_DEVICES": DevicesMaterial(
        manufacturer=ManufacturerEnum.NVIDIA,
        runtime_env="NVIDIA_VISIBLE_DEVICES",
        backend_env=["CUDA_VISIBLE_DEVICES"],
        cdi="nvidia.com/gpu",
        runtime_values={"0": "0"},
        backend_values={"CUDA_VISIBLE_DEVICES": {"0": "0"}},
    ),
}
_AMD_MATERIALS = {
    "AMD_VISIBLE_DEVICES": DevicesMaterial(
        manufacturer=ManufacturerEnum.AMD,
        runtime_env="AMD_VISIBLE_DEVICES",
        backend_env=["HIP_VISIBLE_DEVICES"],
        cdi="amd.com/gpu",
        runtime_values={"0": "0"},
        backend_values={"HIP_VISIBLE_DEVICES": {"0": "0"}},
    ),
}
_INTEL_MATERIALS = {
    "INTEL_VISIBLE_DEVICES": DevicesMaterial(
        manufacturer=ManufacturerEnum.INTEL,
        runtime_env="INTEL_VISIBLE_DEVICES",
        backend_env=["ZE_AFFINITY_MASK"],
        cdi="intel.com/gpu",
        runtime_values={"0": "0", "1": "1"},
        backend_values={"ZE_AFFINITY_MASK": {"0": "0", "1": "1"}},
    ),
}
_DENGLIN_MATERIALS = {
    "DENGLIN_DEVICES": DevicesMaterial(
        manufacturer=ManufacturerEnum.DENGLIN,
        runtime_env="DENGLIN_DEVICES",
        backend_env=["CUDA_VISIBLE_DEVICES"],
        cdi=None,
        runtime_values={"8": "8", "10": "10"},
        backend_values={"CUDA_VISIBLE_DEVICES": {"8": "8", "10": "10"}},
    ),
}
_ASCEND_MATERIALS = {
    "ASCEND_VISIBLE_DEVICES": DevicesMaterial(
        manufacturer=ManufacturerEnum.ASCEND,
        runtime_env="ASCEND_VISIBLE_DEVICES",
        backend_env=["ASCEND_RT_VISIBLE_DEVICES", "NPU_VISIBLE_DEVICES"],
        cdi="huawei.com/npu",
        runtime_values={"0": "0"},
        backend_values={
            "ASCEND_RT_VISIBLE_DEVICES": {"0": "0"},
            "NPU_VISIBLE_DEVICES": {"0": "0"},
        },
    ),
}
_MIXED_MATERIALS = {**_NVIDIA_MATERIALS, **_AMD_MATERIALS}
_MIXED_NVIDIA_INTEL_MATERIALS = {**_NVIDIA_MATERIALS, **_INTEL_MATERIALS}
_MIXED_NVIDIA_DENGLIN_MATERIALS = {**_NVIDIA_MATERIALS, **_DENGLIN_MATERIALS}
_MIXED_ASCEND_DENGLIN_MATERIALS = {**_ASCEND_MATERIALS, **_DENGLIN_MATERIALS}


def _deployer(cls, materials: dict[str, DevicesMaterial] | None):
    # Bypass the deployer's __init__, which reaches out to a live daemon or
    # API server, and pin the materials so _prepare() short-circuits instead
    # of detecting devices.
    deployer = object.__new__(cls)
    Deployer.__init__(deployer, "test")
    deployer._materials = materials
    return deployer


def _container(
    resources: dict,
    privileged: bool = False,
    declared_envs: dict[str, str] | None = None,
) -> Container:
    container_resources = ContainerResources()
    container_resources.update(resources)
    return Container(
        name="default",
        image="gpustack/runner:latest",
        execution=ContainerExecution(privileged=privileged),
        envs=[ContainerEnv(name=n, value=v) for n, v in (declared_envs or {}).items()],
        resources=container_resources,
    )


class _FakeContainers:
    """
    Stand-in for the Docker/Podman clients' container collection.
    """

    def __init__(self, not_found, created: list[dict]):
        self._not_found = not_found
        self._created = created

    def get(self, name):
        raise self._not_found(name)

    def create(self, **kwargs):
        self._created.append(kwargs)
        return SimpleNamespace(name=kwargs.get("name"))


def _docker_container_create_options(
    materials: dict[str, DevicesMaterial] | None,
    container: Container,
    monkeypatch,
    policy: str = "Env",
) -> dict:
    # Keep the requested devices on the given injection path, and generate no
    # CDI specification on the CDI one.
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
    deployer._mutate_create_options = lambda create_options: create_options

    workload = DockerWorkloadPlan(name="test", containers=[container])
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))

    return created[0]


def _docker_container_envs(
    materials: dict[str, DevicesMaterial] | None,
    container: Container,
    monkeypatch,
    policy: str = "Env",
) -> list[tuple[str, str]]:
    create_options = _docker_container_create_options(
        materials,
        container,
        monkeypatch,
        policy,
    )
    return list(create_options["environment"].items())


@pytest.mark.parametrize(
    "resource_key, requested",
    [
        ("huawei.com/devices", "2,3"),
        ("huawei.com/devices", "all"),
        ("gpustack.ai/devices", "2,3"),
    ],
)
def test_docker_rejects_request_without_device_material(
    monkeypatch,
    resource_key,
    requested,
):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_: [],
    )
    container = _container({resource_key: requested}, privileged=True)

    with pytest.raises(OperationError, match=f"requested {resource_key}={requested}"):
        _docker_container_envs(None, container, monkeypatch)


def test_docker_preserves_automap_all_fallback(monkeypatch):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_: [],
    )
    container = _container({"gpustack.ai/devices": "all"})

    assert dict(_docker_container_envs(None, container, monkeypatch)) == {
        "UNKNOWN_RUNTIME_VISIBLE_DEVICES": "all",
    }


def test_docker_retries_device_detection_after_empty_result(monkeypatch):
    devices = iter(
        [
            [],
            [
                Device(
                    manufacturer=ManufacturerEnum.ASCEND,
                    index=index,
                    name="Ascend 910B2",
                    uuid=str(index),
                    appendix={},
                )
                for index in range(4)
            ],
        ],
    )
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_: next(devices),
    )
    deployer = _deployer(DockerDeployer, None)
    runtime_env = "ASCEND_VISIBLE_DEVICES"

    assert deployer.get_runtime_visible_devices(runtime_env) == []
    assert deployer.get_runtime_visible_devices(runtime_env) == ["0", "1", "2", "3"]
    assert deployer.map_backend_visible_devices([runtime_env], ["2", "3"]) == {
        "ASCEND_RT_VISIBLE_DEVICES": "2,3",
        "NPU_VISIBLE_DEVICES": "2,3",
    }


def test_denglin_defaults_register_docker_device_injection():
    assert (
        envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_DOCKER_RUNTIME[
            "denglinai.com/devices"
        ]
        == "dlrt"
    )
    assert (
        envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES[
            "denglinai.com/devices"
        ]
        == "DENGLIN_DEVICES"
    )
    assert envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_BACKEND_VISIBLE_DEVICES[
        "denglinai.com/devices"
    ] == ["CUDA_VISIBLE_DEVICES"]


def test_denglin_docker_uses_dlrt_and_requested_physical_devices(monkeypatch):
    create_options = _docker_container_create_options(
        _DENGLIN_MATERIALS,
        _container({"denglinai.com/devices": "10,8"}),
        monkeypatch,
    )

    assert create_options["runtime"] == "dlrt"
    assert create_options["environment"]["DENGLIN_DEVICES"] == "10,8"
    assert "CUDA_VISIBLE_DEVICES" not in create_options["environment"]


def test_denglin_automap_selects_dlrt(monkeypatch):
    create_options = _docker_container_create_options(
        _DENGLIN_MATERIALS,
        _container({"gpustack.ai/devices": "10,8"}),
        monkeypatch,
    )

    assert create_options["runtime"] == "dlrt"
    assert create_options["environment"]["DENGLIN_DEVICES"] == "10,8"


def test_denglin_privileged_container_uses_physical_backend_indexes(monkeypatch):
    create_options = _docker_container_create_options(
        _DENGLIN_MATERIALS,
        _container({"denglinai.com/devices": "10,8"}, privileged=True),
        monkeypatch,
    )

    assert create_options["runtime"] == "dlrt"
    assert create_options["environment"]["DENGLIN_DEVICES"] == "8,10"
    assert create_options["environment"]["CUDA_VISIBLE_DEVICES"] == "10,8"


def test_unmapped_resource_keeps_docker_default_runtime():
    create_options = {"name": "example"}

    _set_resource_runtime(create_options, "nvidia.com/devices")

    assert create_options == {"name": "example"}


def test_conflicting_resource_runtimes_are_rejected():
    create_options = {"runtime": "nvidia"}

    with pytest.raises(OperationError, match="Cannot use Docker runtimes"):
        _set_resource_runtime(create_options, "denglinai.com/devices")


def test_matching_resource_runtime_is_idempotent():
    create_options = {"runtime": "dlrt"}

    _set_resource_runtime(create_options, "denglinai.com/devices")

    assert create_options == {"runtime": "dlrt"}


def test_denglin_materials_use_real_default_cdi_configuration(monkeypatch):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_: [
            Device(
                manufacturer=ManufacturerEnum.DENGLIN,
                index=10,
                name="Denglin GPU",
                uuid="GPU-denglin-test",
                appendix={},
            ),
        ],
    )

    materials = _deployer(DockerDeployer, None)._detect_materials()

    assert materials["DENGLIN_DEVICES"].cdi is None
    assert materials["DENGLIN_DEVICES"].runtime_values == {"10": "10"}


def test_denglin_docker_cdi_policy_is_rejected(monkeypatch):
    with pytest.raises(OperationError, match="No CDI kind configured"):
        _docker_container_create_options(
            _DENGLIN_MATERIALS,
            _container({"denglinai.com/devices": "10"}),
            monkeypatch,
            policy="CDI",
        )


@pytest.mark.parametrize(
    "resources",
    [
        {"gpustack.ai/devices": "10"},
        {"nvidia.com/devices": "0", "denglinai.com/devices": "10"},
    ],
    ids=["automap", "separate resource requests"],
)
def test_docker_rejects_mixed_runtime_and_unmapped_devices(monkeypatch, resources):
    with pytest.raises(OperationError, match="unmapped accelerator"):
        _docker_container_create_options(
            _MIXED_NVIDIA_DENGLIN_MATERIALS,
            _container(resources),
            monkeypatch,
        )


def test_explicit_nvidia_request_on_hybrid_host_keeps_default_runtime(monkeypatch):
    create_options = _docker_container_create_options(
        _MIXED_NVIDIA_DENGLIN_MATERIALS,
        _container({"nvidia.com/devices": "0"}),
        monkeypatch,
    )

    assert "runtime" not in create_options
    assert create_options["environment"]["NVIDIA_VISIBLE_DEVICES"] == "0"
    assert "DENGLIN_DEVICES" not in create_options["environment"]


def test_concurrent_device_mapping_waits_for_detection(monkeypatch):
    detection_started = Event()
    finish_detection = Event()
    lookup_started = Event()
    deployer = _deployer(DockerDeployer, None)
    runtime_env = "ASCEND_VISIBLE_DEVICES"

    def detect(**_):
        assert not detection_started.is_set()
        detection_started.set()
        assert finish_detection.wait(timeout=5)
        return [
            Device(
                manufacturer=ManufacturerEnum.ASCEND,
                index=0,
                name="Ascend 910B2",
                uuid="0",
                appendix={},
            ),
        ]

    def lookup():
        lookup_started.set()
        return deployer.map_backend_visible_devices([runtime_env], ["0"])

    monkeypatch.setattr("gpustack_runtime.deployer.__types__.detect_devices", detect)
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(deployer.get_runtime_visible_devices, runtime_env)
        try:
            assert detection_started.wait(timeout=5)
            second = executor.submit(lookup)
            assert lookup_started.wait(timeout=5)
            assert deployer._materials is None
        finally:
            finish_detection.set()
        assert first.result(timeout=5) == ["0"]
        assert second.result(timeout=5) == {
            "ASCEND_RT_VISIBLE_DEVICES": "0",
            "NPU_VISIBLE_DEVICES": "0",
        }


def _podman_container_create_options(
    materials: dict[str, DevicesMaterial],
    container: Container,
    monkeypatch,
) -> dict:
    # Podman always requests devices via CDI,
    # skip generating the CDI specification.
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_PODMAN_CDI_SPECS_GENERATE", False)

    created: list[dict] = []
    deployer = _deployer(PodmanDeployer, materials)
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(podman.errors.NotFound, created),
    )
    deployer._get_image = lambda *_args, **_kwargs: container.image
    deployer._mutate_create_options = lambda create_options: create_options

    workload = PodmanWorkloadPlan(name="test", containers=[container])
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))

    return created[0]


def _podman_container_envs(
    materials: dict[str, DevicesMaterial],
    container: Container,
    monkeypatch,
) -> list[tuple[str, str]]:
    create_options = _podman_container_create_options(materials, container, monkeypatch)
    return list(create_options["environment"].items())


def _kubernetes_container_envs(
    materials: dict[str, DevicesMaterial],
    container: Container,
    monkeypatch,
    policy: str = "env",
) -> list[tuple[str, str]]:
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.get_resource_injection_policy",
        lambda *_args: policy,
    )
    # Resolving the RuntimeClass reads the cluster.
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes._resolve_runtime_class_name",
        lambda *_args: None,
    )

    class _FakeCoreV1Api:
        def __init__(self, client=None):
            pass

        def read_namespaced_pod(self, name, namespace):
            raise kubernetes.client.exceptions.ApiException(status=404)

        def create_namespaced_pod(self, namespace, body):
            return body

    monkeypatch.setattr(kubernetes.client, "CoreV1Api", _FakeCoreV1Api)

    deployer = _deployer(KubernetesDeployer, materials)
    deployer._client = None
    deployer._node_name = None
    deployer._image_pull_secret = None
    deployer._mutate_create_pod = lambda pod: pod

    workload = KubernetesWorkloadPlan(
        name="test",
        namespace="default",
        containers=[container],
    )
    workload.validate_and_default()
    pod = deployer._create_pod(workload, {})

    return [(e.name, e.value) for e in pod.spec.containers[0].env]


@pytest.mark.parametrize(
    "runner, policy",
    [
        (_podman_container_envs, None),
        (_kubernetes_container_envs, "kdp"),
    ],
    ids=["podman", "kubernetes KDP"],
)
@pytest.mark.parametrize(
    "resource_key",
    ["denglinai.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_denglin_cdi_injection_is_rejected_without_a_cdi_kind(
    runner,
    policy,
    resource_key,
    monkeypatch,
):
    policy_kwargs = {} if policy is None else {"policy": policy}
    with pytest.raises(OperationError, match="No CDI kind configured"):
        runner(
            _DENGLIN_MATERIALS,
            _container({resource_key: "10"}),
            monkeypatch,
            **policy_kwargs,
        )


@pytest.mark.parametrize(
    "resource_key",
    ["denglinai.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_denglin_kubernetes_env_injection_is_rejected(resource_key, monkeypatch):
    with pytest.raises(OperationError, match="Denglin devices require dlrt"):
        _kubernetes_container_envs(
            _DENGLIN_MATERIALS,
            _container({resource_key: "10"}),
            monkeypatch,
        )


@pytest.mark.parametrize(
    "runner",
    [_podman_container_envs, _kubernetes_container_envs],
    ids=["podman", "kubernetes"],
)
def test_denglin_request_without_detected_devices_is_rejected(runner, monkeypatch):
    with pytest.raises(OperationError, match="no detected devices"):
        runner({}, _container({"denglinai.com/devices": "10"}), monkeypatch)


def test_explicit_ascend_request_on_hybrid_host_is_unaffected_in_podman(monkeypatch):
    create_options = _podman_container_create_options(
        _MIXED_ASCEND_DENGLIN_MATERIALS,
        _container({"huawei.com/devices": "0"}),
        monkeypatch,
    )

    assert create_options["devices"] == ["huawei.com/npu=0"]
    assert "DENGLIN_DEVICES" not in create_options["environment"]


def test_explicit_ascend_request_on_hybrid_host_is_unaffected_in_kubernetes(
    monkeypatch,
):
    container_envs = dict(
        _kubernetes_container_envs(
            _MIXED_ASCEND_DENGLIN_MATERIALS,
            _container({"huawei.com/devices": "0"}),
            monkeypatch,
        ),
    )

    assert container_envs["ASCEND_VISIBLE_DEVICES"] == "0"
    assert "DENGLIN_DEVICES" not in container_envs


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found, policy",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound, "CDI"),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound, None),
    ],
    ids=["docker", "podman"],
)
def test_async_creation_preserves_missing_cdi_error(
    deployer_cls,
    plan_cls,
    not_found,
    policy,
    monkeypatch,
):
    if policy is not None:
        monkeypatch.setattr(
            envs,
            "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
            policy,
        )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DOCKER_CDI_SPECS_GENERATE", False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_PODMAN_CDI_SPECS_GENERATE", False)
    monkeypatch.setattr(
        "gpustack_runtime.deployer.docker.warn_incompatible_ascend_ranktable",
        lambda: None,
    )

    deployer = _deployer(deployer_cls, _DENGLIN_MATERIALS)
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(not_found, []),
    )
    deployer._prepare_mirrored_deployment = lambda: None
    deployer.is_supported = lambda: True
    deployer._create_ephemeral_volumes = lambda _workload: {}
    deployer._create_pause_container = lambda _workload: SimpleNamespace(id="pause")
    deployer._get_image = lambda *_args, **_kwargs: "gpustack/runner:latest"
    deployer._mutate_create_options = lambda options: options
    workload = plan_cls(
        name="test",
        containers=[_container({"denglinai.com/devices": "10"})],
    )

    try:
        with pytest.raises(OperationError, match="No CDI kind configured"):
            deployer.create(workload)
    finally:
        deployer.close()


@pytest.mark.parametrize(
    "name, materials, runtime_envs, expected",
    [
        (
            "NVIDIA",
            _NVIDIA_MATERIALS,
            ["NVIDIA_VISIBLE_DEVICES"],
            {"CUDA_DEVICE_ORDER": "PCI_BUS_ID"},
        ),
        (
            "non-NVIDIA",
            _AMD_MATERIALS,
            ["AMD_VISIBLE_DEVICES"],
            {},
        ),
        (
            "mixed manufacturers",
            _MIXED_MATERIALS,
            ["NVIDIA_VISIBLE_DEVICES", "AMD_VISIBLE_DEVICES"],
            {"CUDA_DEVICE_ORDER": "PCI_BUS_ID"},
        ),
        (
            "Intel",
            _INTEL_MATERIALS,
            ["INTEL_VISIBLE_DEVICES"],
            {"ZE_ENABLE_PCI_ID_DEVICE_ORDER": "1"},
        ),
        (
            "mixed NVIDIA and Intel",
            _MIXED_NVIDIA_INTEL_MATERIALS,
            ["NVIDIA_VISIBLE_DEVICES", "INTEL_VISIBLE_DEVICES"],
            {
                "CUDA_DEVICE_ORDER": "PCI_BUS_ID",
                "ZE_ENABLE_PCI_ID_DEVICE_ORDER": "1",
            },
        ),
        (
            "unknown runtime visible devices env",
            _NVIDIA_MATERIALS,
            ["UNKNOWN_RUNTIME_VISIBLE_DEVICES"],
            {},
        ),
        (
            "no runtime visible devices env",
            _NVIDIA_MATERIALS,
            [],
            {},
        ),
    ],
)
def test_map_visible_devices_ordering(name, materials, runtime_envs, expected):
    deployer = _deployer(DockerDeployer, materials)
    actual = deployer.map_visible_devices_ordering(runtime_envs)
    assert actual == expected, f"case {name} expected {expected}, but got {actual}"


@pytest.mark.parametrize(
    "runner",
    [
        _docker_container_envs,
        _podman_container_envs,
        _kubernetes_container_envs,
    ],
    ids=["docker", "podman", "kubernetes"],
)
@pytest.mark.parametrize(
    "name, materials, resources, privileged, declared_envs, expected",
    [
        (
            "all devices",
            _NVIDIA_MATERIALS,
            {"nvidia.com/devices": "all"},
            False,
            None,
            ["PCI_BUS_ID"],
        ),
        (
            "specific devices, privileged",
            _NVIDIA_MATERIALS,
            {"nvidia.com/devices": "0"},
            True,
            None,
            ["PCI_BUS_ID"],
        ),
        (
            "specific devices, unprivileged",
            _NVIDIA_MATERIALS,
            {"nvidia.com/devices": "0"},
            False,
            None,
            [],
        ),
        (
            # Several devices number themselves inside the container just as
            # "all" does, so the ordering is pinned without privilege and
            # without asking for every device of the host.
            "several specific devices, unprivileged",
            _NVIDIA_MATERIALS,
            {"nvidia.com/devices": "0,1"},
            False,
            None,
            ["PCI_BUS_ID"],
        ),
        (
            # "all" on a single-device host resolves to one device, which has
            # no ordering to pin -- the request is measured, not special-cased.
            "all devices on a single-device host",
            _SINGLE_NVIDIA_MATERIALS,
            {"nvidia.com/devices": "all"},
            False,
            None,
            [],
        ),
        (
            "all devices, non-NVIDIA",
            _AMD_MATERIALS,
            {"amd.com/devices": "all"},
            False,
            None,
            [],
        ),
        (
            "all devices, ordering declared by the container",
            _NVIDIA_MATERIALS,
            {"nvidia.com/devices": "all"},
            False,
            {"CUDA_DEVICE_ORDER": "FASTEST_FIRST"},
            ["FASTEST_FIRST"],
        ),
        (
            "all devices, auto-mapped on a mixed-manufacturer node",
            _MIXED_MATERIALS,
            {"gpustack.ai/devices": "all"},
            False,
            None,
            ["PCI_BUS_ID"],
        ),
    ],
)
def test_visible_devices_ordering_injection(
    name,
    materials,
    resources,
    privileged,
    declared_envs,
    expected,
    runner,
    monkeypatch,
):
    container_envs = runner(
        materials,
        _container(resources, privileged, declared_envs),
        monkeypatch,
    )
    actual = [v for n, v in container_envs if n == _ORDERING_ENV]
    assert actual == expected, f"case {name} expected {expected}, but got {actual}"


@pytest.mark.parametrize(
    "runner",
    [
        _docker_container_envs,
        _podman_container_envs,
        _kubernetes_container_envs,
    ],
    ids=["docker", "podman", "kubernetes"],
)
@pytest.mark.parametrize(
    "name, resources, privileged, declared_envs, expected",
    [
        (
            "all devices",
            {"intel.com/devices": "all"},
            False,
            None,
            ["1"],
        ),
        (
            "specific device, privileged",
            {"intel.com/devices": "0"},
            True,
            None,
            ["1"],
        ),
        (
            "ordering declared by the container",
            {"intel.com/devices": "all"},
            False,
            {"ZE_ENABLE_PCI_ID_DEVICE_ORDER": "0"},
            ["0"],
        ),
    ],
)
def test_intel_visible_devices_ordering_injection(
    name,
    resources,
    privileged,
    declared_envs,
    expected,
    runner,
    monkeypatch,
):
    container_envs = runner(
        _INTEL_MATERIALS,
        _container(resources, privileged, declared_envs),
        monkeypatch,
    )
    actual = [v for n, v in container_envs if n == "ZE_ENABLE_PCI_ID_DEVICE_ORDER"]
    assert actual == expected, f"case {name} expected {expected}, but got {actual}"


@pytest.mark.parametrize(
    "name, resources, expected",
    [
        ("specific device", {"intel.com/devices": "0"}, []),
        ("several specific devices", {"intel.com/devices": "0,1"}, ["1"]),
    ],
)
@pytest.mark.parametrize(
    "runner",
    [
        lambda m, c, mp: _docker_container_envs(m, c, mp, policy="CDI"),
        _podman_container_envs,
    ],
    ids=["docker with CDI", "podman"],
)
def test_intel_ordering_injection_in_an_unprivileged_container_through_cdi(
    name,
    resources,
    expected,
    runner,
    monkeypatch,
):
    container_envs = runner(_INTEL_MATERIALS, _container(resources), monkeypatch)
    actual = [v for n, v in container_envs if n == "ZE_ENABLE_PCI_ID_DEVICE_ORDER"]
    assert actual == expected, f"case {name} expected {expected}, but got {actual}"


@pytest.mark.parametrize(
    "runner",
    [_docker_container_envs, _kubernetes_container_envs],
    ids=["docker", "kubernetes"],
)
def test_intel_devices_are_refused_by_an_unprivileged_container_without_cdi(
    runner,
    monkeypatch,
):
    # Nothing reads INTEL_VISIBLE_DEVICES, so the container would start without
    # any device: refuse it instead.
    with pytest.raises(OperationError, match="Intel devices can only"):
        runner(
            _INTEL_MATERIALS,
            _container({"intel.com/devices": "0"}),
            monkeypatch,
        )


@pytest.mark.parametrize(
    "manufacturer, display_name, resource_key, runtime_env, backend_env, cdi_kind",
    [
        (
            ManufacturerEnum.HYGON,
            "Hygon",
            "hygon.com/devices",
            "HYGON_VISIBLE_DEVICES",
            ["HIP_VISIBLE_DEVICES"],
            "hygon.com/dcu",
        ),
        (
            ManufacturerEnum.METAX,
            "MetaX",
            "metax-tech.com/devices",
            "CUDA_VISIBLE_DEVICES",
            ["CUDA_VISIBLE_DEVICES"],
            "metax-tech.com/gpu",
        ),
        (
            ManufacturerEnum.THEAD,
            "T-Head",
            "alibabacloud.com/devices",
            "NVIDIA_VISIBLE_DEVICES",
            ["CUDA_VISIBLE_DEVICES"],
            "alibabacloud.com/ppu",
        ),
    ],
    ids=["hygon", "metax", "thead"],
)
@pytest.mark.parametrize(
    "runner",
    [_docker_container_envs, _kubernetes_container_envs],
    ids=["docker", "kubernetes"],
)
def test_no_runtime_vendors_are_refused_by_an_unprivileged_env_container(
    manufacturer,
    display_name,
    resource_key,
    runtime_env,
    backend_env,
    cdi_kind,
    runner,
    monkeypatch,
):
    materials = {
        runtime_env: DevicesMaterial(
            manufacturer=manufacturer,
            runtime_env=runtime_env,
            backend_env=backend_env,
            cdi=cdi_kind,
            runtime_values={"0": "0"},
            backend_values={ben: {"0": "0"} for ben in backend_env},
        ),
    }

    with pytest.raises(OperationError, match=f"{display_name} devices can only"):
        runner(
            materials,
            _container({resource_key: "0"}),
            monkeypatch,
        )


@pytest.mark.parametrize(
    "name, resources, expected",
    [
        (
            "all devices",
            {"nvidia.com/devices": "all"},
            ["PCI_BUS_ID"],
        ),
        (
            "specific devices",
            {"nvidia.com/devices": "0"},
            [],
        ),
    ],
)
def test_visible_devices_ordering_injection_with_device_plugin(
    name,
    resources,
    expected,
    monkeypatch,
):
    # Under the KDP injection policy the devices are allocated by a device
    # plugin, so a privileged request loses its privilege: an "all" request
    # still receives every card and gets the ordering pinned, a specific
    # request does not.
    container_envs = _kubernetes_container_envs(
        _NVIDIA_MATERIALS,
        _container(resources, privileged=True),
        monkeypatch,
        policy="kdp",
    )
    actual = [v for n, v in container_envs if n == _ORDERING_ENV]
    assert actual == expected, f"case {name} expected {expected}, but got {actual}"


def _ascend_310p_devices() -> list[Device]:
    """
    Reproduce the 4 x Atlas 300I Pro (Ascend 310P3) layout from issue #6747:
    DCMI logic ids 0..3, driver physical ids 0, 2, 4, 6 (/dev/davinci0,2,4,6).
    """
    return [
        Device(
            manufacturer=ManufacturerEnum.ASCEND,
            index=logic_id,
            name="Ascend310P3",
            uuid=f"DIE-{logic_id}",
            appendix={"physical_id": physical_id},
        )
        for logic_id, physical_id in ((0, 0), (1, 2), (2, 4), (3, 6))
    ]


def test_prepare_maps_ascend_runtime_values_to_physical_ids(monkeypatch):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: _ascend_310p_devices(),
    )
    deployer = object.__new__(DockerDeployer)
    Deployer.__init__(deployer, "test")

    materials = deployer._get_materials()

    ascend_material = materials["ASCEND_VISIBLE_DEVICES"]
    assert ascend_material.runtime_values == {
        "0": "0",
        "1": "2",
        "2": "4",
        "3": "6",
    }
    assert ascend_material.backend_values == {
        "ASCEND_RT_VISIBLE_DEVICES": {"0": "0", "1": "1", "2": "2", "3": "3"},
        "NPU_VISIBLE_DEVICES": {"0": "0", "1": "1", "2": "2", "3": "3"},
    }
    assert deployer.get_runtime_visible_devices("ASCEND_VISIBLE_DEVICES", "plain") == [
        "0",
        "2",
        "4",
        "6",
    ]
    assert deployer.map_runtime_visible_devices(
        "ASCEND_VISIBLE_DEVICES",
        ["1", "3"],
        "plain",
    ) == ["2", "6"]
    assert deployer.map_runtime_visible_devices(
        "ASCEND_VISIBLE_DEVICES",
        ["1", "3"],
        "cdi",
    ) == ["huawei.com/npu=2", "huawei.com/npu=6"]


@pytest.mark.parametrize(
    "runner",
    [
        _docker_container_envs,
        _kubernetes_container_envs,
    ],
    ids=["docker", "kubernetes"],
)
@pytest.mark.parametrize(
    "name, resources, privileged, expected_envs",
    [
        (
            "privileged single card uses all physical ids for runtime and aligned index for backend",
            {"huawei.com/devices": "2"},
            True,
            {
                "ASCEND_VISIBLE_DEVICES": "0,2,4,6",
                "ASCEND_RT_VISIBLE_DEVICES": "2",
                "NPU_VISIBLE_DEVICES": "2",
            },
        ),
        (
            "unprivileged subset maps logic ids to physical ids",
            {"huawei.com/devices": "1,3"},
            False,
            {
                "ASCEND_VISIBLE_DEVICES": "2,6",
            },
        ),
    ],
)
def test_ascend_env_injection_uses_physical_ids(
    name,
    resources,
    privileged,
    expected_envs,
    runner,
    monkeypatch,
):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: _ascend_310p_devices(),
    )
    probe_deployer = object.__new__(DockerDeployer)
    Deployer.__init__(probe_deployer, "test")
    materials = probe_deployer._get_materials()

    container_envs = dict(
        runner(
            materials,
            _container(resources, privileged=privileged),
            monkeypatch,
        ),
    )

    for env_key, expected_val in expected_envs.items():
        assert container_envs.get(env_key) == expected_val, f"case {name}: {env_key}"
    if not privileged:
        assert "ASCEND_RT_VISIBLE_DEVICES" not in container_envs
        assert "NPU_VISIBLE_DEVICES" not in container_envs


def test_the_intel_affinity_mask_selects_by_the_index_of_the_device(monkeypatch):
    # An integrated GPU that is not reported leaves the indexes starting at 1. The
    # mask must carry the index itself, not the position among the detected devices,
    # and UUID requests must also translate to the card's ordinal.
    devices = [
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=1,
            uuid="0000-2b-00-0-0xe211",
            appendix={"numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=2,
            uuid="0000-2f-00-0-0xe211",
            appendix={"numa": "1"},
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_: devices,
    )
    deployer = _deployer(DockerDeployer, None)
    materials = deployer._detect_materials()
    assert materials["INTEL_VISIBLE_DEVICES"].backend_values == {
        "ZE_AFFINITY_MASK": {
            "1": "1",
            "0000-2b-00-0-0xe211": "1",
            "2": "2",
            "0000-2f-00-0-0xe211": "2",
        },
    }
    deployer._materials = materials
    assert deployer.map_backend_visible_devices(
        ["INTEL_VISIBLE_DEVICES"],
        ["0000-2f-00-0-0xe211"],
    ) == {"ZE_AFFINITY_MASK": "2"}
    assert deployer.map_backend_visible_devices(
        ["INTEL_VISIBLE_DEVICES"],
        ["0000-2b-00-0-0xe211", "2"],
    ) == {"ZE_AFFINITY_MASK": "1,2"}
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.envs.GPUSTACK_RUNTIME_DEPLOY_NUMA_AFFINITY",
        True,
        raising=False,
    )
    assert (
        deployer.map_visible_devices_affinities(
            ["INTEL_VISIBLE_DEVICES"],
            ["0000-2f-00-0-0xe211"],
        )["cpuset_mems"]
        == "1"
    )


@pytest.mark.parametrize(
    "runner",
    [_docker_container_envs, _kubernetes_container_envs],
    ids=["docker", "kubernetes"],
)
def test_intel_uuid_request_in_privileged_container_maps_to_ordinal(
    runner,
    monkeypatch,
):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=1,
            uuid="0000-2b-00-0-0xe211",
        ),
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=2,
            uuid="0000-2f-00-0-0xe211",
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_: devices,
    )
    materials = _deployer(DockerDeployer, None)._detect_materials()
    container_envs = dict(
        runner(
            materials,
            _container({"intel.com/devices": "0000-2f-00-0-0xe211"}, privileged=True),
            monkeypatch,
        ),
    )
    assert container_envs["ZE_AFFINITY_MASK"] == "2"


@pytest.mark.parametrize(
    "runner",
    [_docker_container_envs, _kubernetes_container_envs],
    ids=["docker", "kubernetes"],
)
def test_intel_unknown_uuid_is_refused_in_privileged_container(
    runner,
    monkeypatch,
):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.INTEL,
            index=1,
            uuid="0000-2b-00-0-0xe211",
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_: devices,
    )
    materials = _deployer(DockerDeployer, None)._detect_materials()
    with pytest.raises(OperationError, match="Unknown Intel device"):
        runner(
            materials,
            _container({"intel.com/devices": "0000-ff-00-0-0xe211"}, privileged=True),
            monkeypatch,
        )


def _ascend_a5_devices(
    *,
    physical_index_priority: bool = False,
    hccl_topo_file_path: str
    | None = "/usr/local/Ascend/driver/topo/950/atlas_850_1.json",
) -> list[Device]:
    """
    Ascend A5 layout where DCMI logic_id (0, 1) differs from physical_id (2, 4).
    """
    devices = []
    for logic_id, physical_id in ((0, 2), (1, 4)):
        appendix: dict[str, object] = {
            "arch_family": "Ascend950PR",
            "logic_id": logic_id,
            "physical_id": physical_id,
        }
        if hccl_topo_file_path is not None:
            appendix["hccl_topo_file_path"] = hccl_topo_file_path
        devices.append(
            Device(
                manufacturer=ManufacturerEnum.ASCEND,
                index=physical_id if physical_index_priority else logic_id,
                name="Ascend950PR",
                uuid=f"A5-DIE-{logic_id}",
                appendix=appendix,
            ),
        )
    return devices


@pytest.mark.parametrize(
    "physical_index_priority, expected_runtime_values, requested_index",
    [
        (False, {"0": "0", "1": "1"}, "1"),
        (True, {"2": "0", "4": "1"}, "4"),
    ],
    ids=["logic_index", "physical_index_priority"],
)
def test_prepare_maps_ascend_a5_runtime_values_to_logic_ids_and_exposes_topo(
    physical_index_priority,
    expected_runtime_values,
    requested_index,
    monkeypatch,
):
    topo_path = "/usr/local/Ascend/driver/topo/950/atlas_850_1.json"
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: _ascend_a5_devices(
            physical_index_priority=physical_index_priority,
            hccl_topo_file_path=topo_path,
        ),
    )
    deployer = _deployer(DockerDeployer, None)

    materials = deployer._get_materials()

    ascend_material = materials["ASCEND_VISIBLE_DEVICES"]
    assert ascend_material.runtime_values == expected_runtime_values
    assert ascend_material.hccl_topo_file_path == topo_path
    assert deployer.get_hccl_topo_file_path("ASCEND_VISIBLE_DEVICES") == topo_path
    assert deployer.get_hccl_topo_file_path("UNKNOWN_VISIBLE_DEVICES") is None
    assert deployer.get_runtime_visible_devices("ASCEND_VISIBLE_DEVICES", "plain") == [
        "0",
        "1",
    ]
    assert deployer.map_runtime_visible_devices(
        "ASCEND_VISIBLE_DEVICES",
        [requested_index],
        "plain",
    ) == ["1"]
    assert deployer.map_runtime_visible_devices(
        "ASCEND_VISIBLE_DEVICES",
        [requested_index],
        "cdi",
    ) == ["huawei.com/npu=1"]


@pytest.mark.parametrize(
    "runner",
    [_docker_container_envs, _kubernetes_container_envs],
    ids=["docker", "kubernetes"],
)
@pytest.mark.parametrize(
    "physical_index_priority, requested_index",
    [(False, "1"), (True, "4")],
    ids=["logic_index", "physical_index_priority"],
)
def test_ascend_a5_env_injection_uses_logic_ids(
    runner,
    physical_index_priority,
    requested_index,
    monkeypatch,
):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: _ascend_a5_devices(
            physical_index_priority=physical_index_priority,
        ),
    )
    materials = _deployer(DockerDeployer, None)._get_materials()

    container_envs = dict(
        runner(
            materials,
            _container({"huawei.com/devices": requested_index}, privileged=False),
            monkeypatch,
        ),
    )

    assert container_envs["ASCEND_VISIBLE_DEVICES"] == "1"


def test_prepare_handles_mixed_a2_a5_and_synthetic_a5_logic_id_fallback(monkeypatch):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ASCEND,
            index=0,
            name="Ascend910B4",
            uuid="A2-0",
            appendix={
                "arch_family": "Ascend910B4",
                "logic_id": 0,
                "physical_id": 2,
            },
        ),
        Device(
            manufacturer=ManufacturerEnum.ASCEND,
            index=3,
            name="Ascend950DT",
            uuid="A5-3",
            appendix={
                "arch_family": "Ascend950DT",
                "physical_id": 7,
                "hccl_topo_file_path": "/usr/local/Ascend/driver/topo/950/atlas_950_1.json",
            },
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: devices,
    )
    deployer = _deployer(DockerDeployer, None)

    materials = deployer._get_materials()

    ascend_material = materials["ASCEND_VISIBLE_DEVICES"]
    assert ascend_material.runtime_values == {
        "0": "2",
        "3": "3",
    }
    assert (
        ascend_material.hccl_topo_file_path
        == "/usr/local/Ascend/driver/topo/950/atlas_950_1.json"
    )
    assert (
        deployer.get_hccl_topo_file_path("ASCEND_VISIBLE_DEVICES")
        == "/usr/local/Ascend/driver/topo/950/atlas_950_1.json"
    )


def test_prepare_keeps_non_a5_physical_id_and_omits_hccl_topo(monkeypatch):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ASCEND,
            index=2,
            name="Ascend910B4",
            uuid="A2-2",
            appendix={
                "arch_family": "Ascend910B4",
                "logic_id": 0,
                "physical_id": 2,
                "hccl_topo_file_path": "/should/be/ignored.json",
            },
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: devices,
    )
    deployer = _deployer(DockerDeployer, None)

    materials = deployer._get_materials()

    ascend_material = materials["ASCEND_VISIBLE_DEVICES"]
    assert ascend_material.runtime_values == {"2": "2"}
    assert ascend_material.hccl_topo_file_path is None
    assert deployer.get_hccl_topo_file_path("ASCEND_VISIBLE_DEVICES") is None


def test_kunlunxin_biren_enflame_registered_in_detector_and_cdi():
    expected_manufacturers = (
        ManufacturerEnum.BIREN,
        ManufacturerEnum.ENFLAME,
        ManufacturerEnum.KUNLUNXIN,
    )
    expected_backends = ("supa", "tops", "xre")

    det_manufacturers = detector.available_manufacturers()
    det_backends = detector.available_backends()
    cdi_manufacturers = cdi.available_manufacturers()
    cdi_backends = cdi.available_backends()

    for manu in expected_manufacturers:
        assert manu in det_manufacturers
        assert manu in cdi_manufacturers
    for backend in expected_backends:
        assert backend in det_backends
        assert backend in cdi_backends


def test_prepare_biren_materials_node_id_fallback_and_uuid_resolution(monkeypatch):
    uuid0 = "GPU-biren-0000"
    uuid1 = "GPU-biren-0001"
    devices = [
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=0,
            name="BR104",
            uuid=uuid0,
            appendix={"numa": "0"},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=1,
            name="BR104",
            uuid=uuid1,
            appendix={"node_id": 3, "numa": "1"},
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: devices,
    )
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.map_numa_node_to_cpu_affinity",
        lambda numa: f"cpu-{numa}" if numa else "",
    )
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.envs.GPUSTACK_RUNTIME_DEPLOY_NUMA_AFFINITY",
        True,
        raising=False,
    )

    deployer = _deployer(DockerDeployer, None)
    materials = deployer._get_materials()

    biren_material = materials["BR_PHY_CARDS"]
    assert biren_material.runtime_values == {
        "0": "card_0",
        "1": "card_3",
    }
    assert biren_material.runtime_value_aliases == {
        uuid0: "card_0",
        uuid1: "card_3",
    }
    assert deployer.get_runtime_visible_devices("BR_PHY_CARDS", "plain") == [
        "card_0",
        "card_3",
    ]
    assert deployer.get_runtime_visible_devices("BR_PHY_CARDS", "cdi") == [
        "birentech.com/gpu=card_0",
        "birentech.com/gpu=card_3",
    ]
    assert deployer.get_runtime_visible_devices("BR_PHY_CARDS", "kdp") == {
        "birentech.com/gpu.shared": "2",
    }
    assert deployer.count_requested_devices(["BR_PHY_CARDS"], ["all"]) == 2
    assert deployer.map_runtime_visible_devices("BR_PHY_CARDS", [uuid1], "cdi") == [
        "birentech.com/gpu=card_3",
    ]
    assert deployer.map_runtime_visible_devices("BR_PHY_CARDS", [uuid1], "plain") == [
        "card_3",
    ]
    assert deployer.map_backend_visible_devices(["BR_PHY_CARDS"], [uuid1]) == {
        "SUPA_VISIBLE_DEVICES": "1",
    }
    assert deployer.map_visible_devices_affinities(["BR_PHY_CARDS"], [uuid1]) == {
        "cpuset_cpus": "cpu-1",
        "cpuset_mems": "1",
    }


def test_prepare_enflame_materials_minor_mapping_and_sparse_alignment(monkeypatch):
    devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=0,
            name="S60",
            uuid="GCU-0000",
            appendix={"minor_number": 2},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=1,
            name="S60",
            uuid="GCU-0001",
            appendix={},
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: devices,
    )
    deployer = _deployer(DockerDeployer, None)
    materials = deployer._get_materials()

    enflame_material = materials["ENFLAME_VISIBLE_DEVICES"]
    assert enflame_material.runtime_values == {"0": "2", "1": "1"}
    assert deployer.get_runtime_visible_devices("ENFLAME_VISIBLE_DEVICES", "plain") == [
        "2",
        "1",
    ]
    assert deployer.map_runtime_visible_devices(
        "ENFLAME_VISIBLE_DEVICES",
        ["0", "1"],
        "cdi",
    ) == ["enflame.com/gcu=2", "enflame.com/gcu=1"]

    sparse_devices = [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=2,
            name="S60",
            uuid="GCU-0002",
            appendix={"minor_number": 2},
        ),
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=5,
            name="S60",
            uuid="GCU-0005",
            appendix={"minor_number": 5},
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: sparse_devices,
    )
    sparse_deployer = _deployer(DockerDeployer, None)
    assert sparse_deployer.map_backend_visible_devices(
        ["ENFLAME_VISIBLE_DEVICES"],
        ["2", "5"],
    ) == {"TOPS_VISIBLE_DEVICES": "0,1"}


def test_prepare_kunlunxin_materials_index_and_sparse_alignment(monkeypatch):
    sparse_devices = [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=2,
            name="P800",
            uuid="XPU-0002",
            appendix={"minor_number": 2},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=5,
            name="P800",
            uuid="XPU-0005",
            appendix={"minor_number": 5},
        ),
    ]
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: sparse_devices,
    )
    deployer = _deployer(DockerDeployer, None)
    materials = deployer._get_materials()

    kunlunxin_material = materials["XPU_VISIBLE_DEVICES"]
    assert kunlunxin_material.runtime_values == {"2": "2", "5": "5"}
    assert deployer.get_runtime_visible_devices("XPU_VISIBLE_DEVICES", "cdi") == [
        "kunlunxin.com/xpu=2",
        "kunlunxin.com/xpu=5",
    ]
    assert deployer.map_backend_visible_devices(
        ["XPU_VISIBLE_DEVICES"],
        ["2", "5"],
    ) == {"XPU_VISIBLE_DEVICES": "0,1"}


@pytest.mark.parametrize(
    "manufacturer, runtime_env, device_uuid, appendix",
    [
        (
            ManufacturerEnum.BIREN,
            "BR_PHY_CARDS",
            "GPU-biren-uuid-0",
            {"node_id": 3},
        ),
        (
            ManufacturerEnum.ENFLAME,
            "ENFLAME_VISIBLE_DEVICES",
            "GCU-enflame-uuid-0",
            {"minor_number": 4},
        ),
        (
            ManufacturerEnum.KUNLUNXIN,
            "XPU_VISIBLE_DEVICES",
            "XPU-kunlunxin-uuid-0",
            {"minor_number": 2},
        ),
    ],
    ids=["biren", "enflame", "kunlunxin"],
)
def test_runtime_visible_devices_value_uuid_override_respected(
    manufacturer,
    runtime_env,
    device_uuid,
    appendix,
    monkeypatch,
):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: [
            Device(
                manufacturer=manufacturer,
                index=0,
                name="Accelerator",
                uuid=device_uuid,
                appendix=appendix,
            ),
        ],
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_RUNTIME_VISIBLE_DEVICES_VALUE_UUID",
        {runtime_env},
    )

    deployer = _deployer(DockerDeployer, None)
    materials = deployer._get_materials()

    assert materials[runtime_env].runtime_values == {"0": device_uuid}
    assert deployer.get_runtime_visible_devices(runtime_env, "plain") == [device_uuid]
    assert deployer.map_runtime_visible_devices(
        runtime_env,
        ["0"],
        "plain",
    ) == [device_uuid]
    assert deployer.map_runtime_visible_devices(
        runtime_env,
        [device_uuid],
        "plain",
    ) == [device_uuid]
