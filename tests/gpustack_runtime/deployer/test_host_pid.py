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

from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerProfileEnum,
    Deployer,
    WorkloadPlan,
)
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


def _run_containers() -> list[Container]:
    """A fresh single-RUN-container list; the plan validation mutates it."""
    return [
        Container(
            name="run",
            image="busybox:1.37",
            profile=ContainerProfileEnum.RUN,
        ),
    ]


def _plan(**kwargs) -> WorkloadPlan:
    return WorkloadPlan(
        name="test",
        labels={},
        containers=_run_containers(),
        **kwargs,
    )


def test_workload_plan_defaults_the_host_pid_to_disabled():
    plan = _plan()
    plan.validate_and_default()

    assert plan.host_pid is False


def test_workload_plan_rejects_host_pid_with_pid_shared():
    # Kubernetes rejects hostPID with shareProcessNamespace at the API server
    # and a container joins either the host namespace or the workload one,
    # never both.
    plan = _plan(host_pid=True, pid_shared=True)

    with pytest.raises(ValueError, match="host_pid and pid_shared"):
        plan.validate_and_default()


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


def _created_options(
    deployer_cls,
    plan_cls,
    not_found,
    host_pid=False,
    pid_shared=False,
):
    created: list[dict] = []
    deployer = object.__new__(deployer_cls)
    Deployer.__init__(deployer, "test")
    deployer._materials = {}
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(not_found, created),
    )
    deployer._get_image = lambda *_args, **_kwargs: "busybox:1.37"
    deployer._mutate_create_options = lambda opts: opts

    workload = plan_cls(
        name="test",
        host_pid=host_pid,
        pid_shared=pid_shared,
        containers=_run_containers(),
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
):
    opts = _created_options(deployer_cls, plan_cls, not_found)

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
):
    opts = _created_options(deployer_cls, plan_cls, not_found, host_pid=True)

    assert opts["pid_mode"] == "host"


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
):
    # The workload peers keep sharing the pause container's PID namespace;
    # a branch reorder must not silently drop it.
    opts = _created_options(deployer_cls, plan_cls, not_found, pid_shared=True)

    assert opts["pid_mode"] == expected


def test_kubernetes_pod_declares_the_host_pid_namespace(monkeypatch):
    # The Pod spec is the declarative source of truth on Kubernetes.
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
    deployer._materials = {}
    deployer._client = None
    deployer._node_name = None
    deployer._image_pull_secret = None
    deployer._mutate_create_pod = lambda pod: pod

    workload = KubernetesWorkloadPlan(
        name="test",
        namespace="default",
        host_pid=True,
        containers=_run_containers(),
    )
    workload.validate_and_default()
    pod = deployer._create_pod(workload, {})

    assert pod.spec.host_pid is True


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
