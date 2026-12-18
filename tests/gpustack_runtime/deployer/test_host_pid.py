# The cases below pin the host PID namespace contract: the plan carries the
# opt-in, every deployer forwards it to the runtime, and it stays off unless
# requested. Local guards fake the Docker, Podman and Kubernetes clients, so
# no live runtime is required.
# ruff: noqa: SLF001

from __future__ import annotations as __future_annotations__

from types import SimpleNamespace

import docker.errors
import kubernetes.client
import kubernetes.client.exceptions
import podman.errors
import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerExecution,
    ContainerProfileEnum,
    ContainerResources,
    Deployer,
    DevicesMaterial,
    WorkloadPlan,
    _pid_namespace,
    _resolve_host_pid,
)
from gpustack_runtime.deployer.cdi.ascend import workload_uses_ascend_a5
from gpustack_runtime.deployer.docker import (
    DockerDeployer,
    DockerWorkloadPlan,
)
from gpustack_runtime.deployer.kubernetes import (
    KubernetesDeployer,
    KubernetesWorkloadPlan,
    equal_pods,
)
from gpustack_runtime.deployer.podman import (
    PodmanDeployer,
    PodmanWorkloadPlan,
)
from gpustack_runtime.detector import ManufacturerEnum


def _run_containers(
    resources: dict | None = None,
    privileged: bool = False,
) -> list[Container]:
    """A fresh single-RUN-container list; the plan validation mutates it."""
    container_resources = None
    if resources is not None:
        container_resources = ContainerResources()
        container_resources.update(resources)
    return [
        Container(
            name="run",
            image="busybox:1.37",
            profile=ContainerProfileEnum.RUN,
            resources=container_resources,
            execution=(ContainerExecution(privileged=True) if privileged else None),
        ),
    ]


def _plan(**kwargs) -> WorkloadPlan:
    return WorkloadPlan(
        name="test",
        labels={},
        containers=_run_containers(),
        **kwargs,
    )


def test_workload_plan_leaves_the_host_pid_unset_by_default():
    # Unset means the deployer derives it from the workload's devices.
    plan = _plan()
    plan.validate_and_default()

    assert plan.host_pid is None


def test_workload_plan_prefers_host_pid_over_pid_shared():
    # A resolved host PID namespace, explicit or derived, takes precedence
    # over pid_shared: a container joins either the host namespace or the
    # workload one, never both, and the deployers materialize only the
    # winner. The API-server pair rejection is the deployers' concern.
    plan = _plan(host_pid=True, pid_shared=True)
    plan.validate_and_default()

    assert _resolve_host_pid(plan, uses_ascend_a5=False) is True
    assert _pid_namespace(plan, "container:pause", uses_ascend_a5=False) == "host"


class _FakeContainers:
    """
    Stand-in for the Docker/Podman containers collection, recording the
    create calls it receives.
    """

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


def _ascend_a5_materials(
    arch_family: str = "Ascend950PR",
) -> dict[str, DevicesMaterial]:
    return {
        "ASCEND_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.ASCEND,
            runtime_env="ASCEND_VISIBLE_DEVICES",
            cdi="huawei.com/npu",
            runtime_values={"0": "0"},
            arch_families={"0": arch_family},
        ),
    }


def _created_options(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
    host_pid: bool | None = None,
    pid_shared: bool = False,
    materials: dict[str, DevicesMaterial] | None = None,
    resources: dict | None = None,
    privileged: bool = False,
):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
        "Env",
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_PODMAN_CDI_SPECS_GENERATE", False)
    created: list[dict] = []
    deployer = object.__new__(deployer_cls)
    Deployer.__init__(deployer, "test")
    deployer._materials = materials if materials is not None else {}
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(not_found, created),
    )
    deployer._get_image = lambda *_args, **_kwargs: "busybox:1.37"
    deployer._mutate_create_options = lambda opts: opts

    workload = plan_cls(
        name="test",
        host_pid=host_pid,
        pid_shared=pid_shared,
        containers=_run_containers(resources=resources, privileged=privileged),
    )
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))

    assert len(created) == 1
    return created[0]


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_stay_in_their_own_pid_namespace_by_default(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    opts = _created_options(deployer_cls, plan_cls, not_found, monkeypatch)

    assert "pid_mode" not in opts


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_join_the_host_pid_namespace_when_requested(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        host_pid=True,
    )

    assert opts["pid_mode"] == "host"


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_join_the_host_pid_namespace_on_ascend_a5_by_default(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    # Unset host_pid derives from the workload's devices: Ascend A5 (950)
    # workloads, e.g. vLLM Ascend with CPU binding, get the host PID
    # namespace without the caller having to know the hardware.
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/devices": "0"},
    )

    assert opts["pid_mode"] == "host"


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_stay_in_their_own_pid_namespace_when_explicitly_disabled(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        host_pid=False,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/devices": "0"},
    )

    assert "pid_mode" not in opts


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_stay_in_their_own_pid_namespace_on_other_ascend_devices(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        materials=_ascend_a5_materials(arch_family="Ascend910B1"),
        resources={"huawei.com/devices": "0"},
    )

    assert "pid_mode" not in opts


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_join_the_host_pid_namespace_on_the_automap_key(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"gpustack.ai/devices": "0"},
    )

    assert opts["pid_mode"] == "host"


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_join_the_host_pid_namespace_when_requesting_all(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/devices": "all"},
    )

    assert opts["pid_mode"] == "host"


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (DockerDeployer, DockerWorkloadPlan, docker.errors.NotFound),
        (PodmanDeployer, PodmanWorkloadPlan, podman.errors.NotFound),
    ],
    ids=["docker", "podman"],
)
def test_containers_stay_on_the_requested_devices_when_privileged(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    # The derivation does not widen a privileged container beyond its
    # request; only a node mixing Ascend generations can tell the two
    # readings apart.
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        privileged=True,
        materials={
            "ASCEND_VISIBLE_DEVICES": DevicesMaterial(
                manufacturer=ManufacturerEnum.ASCEND,
                runtime_env="ASCEND_VISIBLE_DEVICES",
                cdi="huawei.com/npu",
                runtime_values={"0": "0", "1": "1"},
                arch_families={"0": "Ascend910B1", "1": "Ascend950PR"},
            ),
        },
        resources={"huawei.com/devices": "0"},
    )

    assert "pid_mode" not in opts


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found, expected",
    [
        (
            DockerDeployer,
            DockerWorkloadPlan,
            docker.errors.NotFound,
            "container:pause",
        ),
        (
            PodmanDeployer,
            PodmanWorkloadPlan,
            podman.errors.NotFound,
            {"nsmode": "container", "value": "pause"},
        ),
    ],
    ids=["docker", "podman"],
)
def test_containers_join_the_pause_pid_namespace_when_shared(
    deployer_cls,
    plan_cls,
    not_found,
    expected,
    monkeypatch,
):
    # The workload peers keep sharing the pause container's PID namespace;
    # a branch reorder must not silently drop it.
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        pid_shared=True,
    )

    assert opts["pid_mode"] == expected


@pytest.mark.parametrize(
    "deployer_cls, plan_cls, not_found",
    [
        (
            DockerDeployer,
            DockerWorkloadPlan,
            docker.errors.NotFound,
        ),
        (
            PodmanDeployer,
            PodmanWorkloadPlan,
            podman.errors.NotFound,
        ),
    ],
    ids=["docker", "podman"],
)
def test_host_pid_wins_over_pid_shared_on_ascend_a5(
    deployer_cls,
    plan_cls,
    not_found,
    monkeypatch,
):
    # The derived host PID namespace takes precedence over pid_shared: the
    # host namespace sees the workload peers too, so the caller's sharing
    # intent loses nothing.
    opts = _created_options(
        deployer_cls,
        plan_cls,
        not_found,
        monkeypatch,
        pid_shared=True,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/devices": "0"},
    )

    assert opts["pid_mode"] == "host"


def _kubernetes_pod(
    monkeypatch,
    materials: dict[str, DevicesMaterial] | None = None,
    resources: dict | None = None,
    **plan_kwargs,
) -> kubernetes.client.V1Pod:
    """Build the Pod a Kubernetes deployer derives for the given plan."""
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.get_resource_injection_policy",
        lambda *_args: "env",
    )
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

    deployer = object.__new__(KubernetesDeployer)
    Deployer.__init__(deployer, "test")
    deployer._materials = materials if materials is not None else {}
    deployer._client = None
    deployer._node_name = None
    deployer._image_pull_secret = None
    deployer._mutate_create_pod = lambda pod: pod

    workload = KubernetesWorkloadPlan(
        name="test",
        namespace="default",
        containers=_run_containers(resources=resources),
        **plan_kwargs,
    )
    workload.validate_and_default()
    return deployer._create_pod(workload, {})


def test_kubernetes_pod_declares_the_host_pid_namespace(monkeypatch):
    # The Pod spec is the declarative source of truth on Kubernetes.
    pod = _kubernetes_pod(monkeypatch, host_pid=True)

    assert pod.spec.host_pid is True


def test_kubernetes_pod_declares_the_host_pid_namespace_on_ascend_a5_by_default(
    monkeypatch,
):
    # Unset host_pid derives from the workload's devices, so an Ascend A5
    # (950) workload does not need the caller to know the hardware.
    pod = _kubernetes_pod(
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/devices": "0"},
    )

    assert pod.spec.host_pid is True


def test_kubernetes_pod_honors_an_explicitly_disabled_host_pid(monkeypatch):
    pod = _kubernetes_pod(
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/devices": "0"},
        host_pid=False,
    )

    assert pod.spec.host_pid is False


def test_kubernetes_pod_declares_the_host_pid_namespace_for_a_device_plugin_request(
    monkeypatch,
):
    # A device plugin family key carries no device indices: the plugin
    # schedules the request, so the derivation checks every detected
    # Ascend device.
    pod = _kubernetes_pod(
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/npu": "1"},
    )

    assert pod.spec.host_pid is True


def test_kubernetes_pod_stays_in_its_own_pid_namespace_for_a_non_a5_device_plugin_request(
    monkeypatch,
):
    pod = _kubernetes_pod(
        monkeypatch,
        materials=_ascend_a5_materials(arch_family="Ascend910B1"),
        resources={"huawei.com/npu": "1"},
    )

    assert pod.spec.host_pid is False


def test_kubernetes_pod_stays_in_its_own_pid_namespace_on_other_ascend_devices(
    monkeypatch,
):
    pod = _kubernetes_pod(
        monkeypatch,
        materials=_ascend_a5_materials(arch_family="Ascend910B1"),
        resources={"huawei.com/devices": "0"},
    )

    assert pod.spec.host_pid is False


def test_kubernetes_host_pid_wins_over_pid_shared_on_ascend_a5(monkeypatch):
    # The API server rejects hostPID together with shareProcessNamespace,
    # so the derived host PID namespace wins and the spec emits only it.
    pod = _kubernetes_pod(
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/devices": "0"},
        pid_shared=True,
    )

    assert pod.spec.host_pid is True
    assert pod.spec.share_process_namespace is False


def _pod(**kwargs) -> kubernetes.client.V1Pod:
    return kubernetes.client.V1Pod(
        metadata=kubernetes.client.V1ObjectMeta(name="test"),
        spec=kubernetes.client.V1PodSpec(
            containers=[
                kubernetes.client.V1Container(name="run", image="busybox:1.37"),
            ],
            **kwargs,
        ),
    )


def test_kubernetes_equal_pods_ignores_the_api_server_default():
    # The API server drops a disabled toggle instead of echoing it back, so a
    # settled False must equal an unset one.
    actual = _pod(host_pid=None)
    desired = _pod(host_pid=False)

    assert equal_pods(actual, desired)


def test_kubernetes_equal_pods_detects_a_changed_host_pid():
    # Toggling the host PID namespace must replace the Pod, otherwise a
    # workload keeps running in the namespace it was created with.
    actual = _pod(host_pid=False)
    desired = _pod(host_pid=True)

    assert not equal_pods(actual, desired)


def _deployer_with_materials(
    materials: dict[str, DevicesMaterial],
) -> DockerDeployer:
    deployer = object.__new__(DockerDeployer)
    Deployer.__init__(deployer, "test")
    deployer._materials = materials
    return deployer


@pytest.mark.parametrize(
    "resource_key, resource_value, arch_families, expected",
    [
        # Integer / string 0 on mapped and automap keys means device index 0.
        ("huawei.com/devices", 0, {"0": "Ascend950PR"}, True),
        ("huawei.com/devices", "0", {"0": "Ascend950PR"}, True),
        ("gpustack.ai/devices", 0, {"0": "Ascend950PR"}, True),
        ("huawei.com/devices", 1, {"0": "Ascend910B1", "1": "Ascend950PR"}, True),
        ("gpustack.ai/devices", 1, {"0": "Ascend910B1", "1": "Ascend950PR"}, True),
        ("huawei.com/devices", 0, {"0": "Ascend910B1", "1": "Ascend950PR"}, False),
        ("gpustack.ai/devices", 0, {"0": "Ascend910B1", "1": "Ascend950PR"}, False),
        # Empty / None / whitespace / comma-only values must not widen to all devices.
        ("huawei.com/devices", None, {"0": "Ascend950PR"}, False),
        ("huawei.com/devices", "", {"0": "Ascend950PR"}, False),
        ("huawei.com/devices", "   ", {"0": "Ascend950PR"}, False),
        ("huawei.com/devices", ",", {"0": "Ascend950PR"}, False),
        ("gpustack.ai/devices", None, {"0": "Ascend950PR"}, False),
        ("gpustack.ai/devices", "", {"0": "Ascend950PR"}, False),
        ("gpustack.ai/devices", " , ", {"0": "Ascend950PR"}, False),
    ],
)
def test_workload_uses_ascend_a5_mapped_and_automap_edge_cases(
    resource_key,
    resource_value,
    arch_families,
    expected,
):
    deployer = _deployer_with_materials(
        {
            "ASCEND_VISIBLE_DEVICES": DevicesMaterial(
                manufacturer=ManufacturerEnum.ASCEND,
                runtime_env="ASCEND_VISIBLE_DEVICES",
                runtime_values={k: k for k in arch_families},
                arch_families=arch_families,
            ),
        },
    )
    plan = WorkloadPlan(
        name="test",
        containers=_run_containers(resources={resource_key: resource_value}),
    )

    assert workload_uses_ascend_a5(deployer, plan) is expected


@pytest.mark.parametrize(
    "resource_key, quantity, expected",
    [
        ("huawei.com/npu", 0, False),
        ("huawei.com/npu", 0.0, False),
        ("huawei.com/npu", "0", False),
        ("huawei.com/npu", "0.0", False),
        ("huawei.com/npu", "0m", False),
        ("huawei.com/npu", "0Ki", False),
        ("huawei.com/npu", "-1", False),
        ("huawei.com/npu", "", False),
        ("huawei.com/npu", "   ", False),
        ("huawei.com/npu", None, False),
        ("huawei.com/npu", False, False),
        ("huawei.com/npu", "invalid", False),
        ("huawei.com/npu.950", "0", False),
        ("huawei.com/npu", 1, True),
        ("huawei.com/npu", 1.0, True),
        ("huawei.com/npu", "1", True),
        ("huawei.com/npu", "1000m", True),
        ("huawei.com/npu.950", "2", True),
    ],
)
def test_workload_uses_ascend_a5_kdp_quantity_edge_cases(
    resource_key,
    quantity,
    expected,
):
    deployer = _deployer_with_materials(_ascend_a5_materials())
    plan = WorkloadPlan(
        name="test",
        containers=_run_containers(resources={resource_key: quantity}),
    )

    assert workload_uses_ascend_a5(deployer, plan, device_plugin=True) is expected


def test_kubernetes_pod_ignores_zero_quantity_kdp_request_for_host_pid(monkeypatch):
    pod = _kubernetes_pod(
        monkeypatch,
        materials=_ascend_a5_materials(),
        resources={"huawei.com/npu": "0"},
    )

    assert pod.spec.host_pid is False
