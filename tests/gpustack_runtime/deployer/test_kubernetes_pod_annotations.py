# Builds the Pod through the deployer's own creation path, without a live
# Kubernetes cluster.
# ruff: noqa: SLF001

import copy

import kubernetes.client
import kubernetes.client.exceptions
import pytest

from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerProfileEnum,
    ContainerResources,
    Deployer,
    DevicesMaterial,
)
from gpustack_runtime.deployer.kubernetes import (
    KubernetesDeployer,
    KubernetesWorkloadPlan,
    equal_pods,
)
from gpustack_runtime.detector import ManufacturerEnum


def _make_deployer(materials=None):
    deployer = object.__new__(KubernetesDeployer)
    Deployer.__init__(deployer, "test")
    deployer._materials = materials or {}
    deployer._client = None
    deployer._node_name = None
    deployer._image_pull_secret = None
    deployer._mutate_create_pod = lambda pod: pod
    deployer._resource_injection_policy = None
    return deployer


def _nvidia_materials():
    return {
        "NVIDIA_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.NVIDIA,
            cdi="nvidia.com/gpu",
            runtime_values={"0": "GPU-0", "1": "GPU-1", "2": "GPU-2"},
        ),
    }


def _create_pod(
    monkeypatch,
    annotations,
    *,
    policy="env",
    materials=None,
    resources=None,
    containers_resources=None,
):
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.get_resource_injection_policy",
        lambda *_args, **_kwargs: policy,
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

    if containers_resources is not None:
        containers = []
        for idx, res in enumerate(containers_resources):
            c_res = None
            if res is not None:
                c_res = ContainerResources()
                c_res.update(res)
            containers.append(
                Container(
                    name=f"run-{idx}",
                    image="busybox:1.37",
                    profile=ContainerProfileEnum.RUN,
                    resources=c_res,
                ),
            )
    else:
        container_resources = None
        if resources is not None:
            container_resources = ContainerResources()
            container_resources.update(resources)
        containers = [
            Container(
                name="run",
                image="busybox:1.37",
                profile=ContainerProfileEnum.RUN,
                resources=container_resources,
            ),
        ]

    deployer = _make_deployer(materials)
    workload = KubernetesWorkloadPlan(
        name="test",
        namespace="default",
        annotations=annotations,
        containers=containers,
    )
    workload.validate_and_default()
    return workload, deployer._create_pod(workload, {})


@pytest.mark.parametrize(
    "annotations",
    [None, {"device.gpustack.ai/accelerator.preferred-id": "GPU-0,GPU-1"}],
)
def test_kubernetes_pod_carries_the_plan_annotations(monkeypatch, annotations):
    workload, pod = _create_pod(monkeypatch, annotations)

    for key, value in (annotations or {}).items():
        assert pod.metadata.annotations[key] == value
    # The deployer's own container annotations never leak back into the plan.
    assert workload.annotations == annotations


def test_kdp_sets_both_required_and_preferred_index_annotations(monkeypatch):
    workload, pod = _create_pod(
        monkeypatch,
        None,
        policy="kdp",
        materials=_nvidia_materials(),
        resources={"nvidia.com/devices": "0,1"},
    )

    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-index"]
        == "0,1"
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == "0,1"
    )
    assert workload.annotations is None


def test_kdp_preserves_explicit_plan_required_annotations(monkeypatch):
    plan_annotations = {
        "device.gpustack.ai/accelerator.required-id": "GPU-0",
        "device.gpustack.ai/accelerator.required-index": "1",
    }
    workload, pod = _create_pod(
        monkeypatch,
        plan_annotations,
        policy="kdp",
        materials=_nvidia_materials(),
        resources={"nvidia.com/devices": "0"},
    )

    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-id"]
        == "GPU-0"
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-index"] == "1"
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == "0"
    )
    assert workload.annotations == plan_annotations


@pytest.mark.parametrize(
    "token",
    ["GPU-0", "007", "+0", "-1", "\uff10", "9223372036854775808"],
)
def test_kdp_skips_required_index_for_non_integer_tokens(monkeypatch, caplog, token):
    _, pod = _create_pod(
        monkeypatch,
        None,
        policy="kdp",
        materials=_nvidia_materials(),
        resources={"nvidia.com/devices": token},
    )

    assert (
        "device.gpustack.ai/accelerator.required-index" not in pod.metadata.annotations
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == token
    )

    assert "Suppressing strict placement (required-index)" in caplog.text
    assert "falling back to preferred-index" in caplog.text
    assert token in caplog.text


def test_kdp_all_only_omits_both_indices(monkeypatch, caplog):
    caplog.set_level("DEBUG", logger="gpustack_runtime.deployer.kubernetes")
    _, pod = _create_pod(
        monkeypatch,
        None,
        policy="kdp",
        materials=_nvidia_materials(),
        resources={"nvidia.com/devices": "all"},
    )
    assert (
        "device.gpustack.ai/accelerator.required-index" not in pod.metadata.annotations
    )
    assert (
        "device.gpustack.ai/accelerator.preferred-index" not in pod.metadata.annotations
    )
    assert "requested all devices" in caplog.text


def test_kdp_caller_preference_does_not_override_required_selection(monkeypatch):
    preferred = "device.gpustack.ai/accelerator.preferred-index"
    _, pod = _create_pod(
        monkeypatch,
        {preferred: "1"},
        policy="kdp",
        materials=_nvidia_materials(),
        resources={"nvidia.com/devices": "0"},
    )
    assert pod.metadata.annotations[preferred] == "1"
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-index"] == "0"
    )


def test_upgrading_from_preferred_index_only_pod_does_not_restart(monkeypatch):
    # Build the desired Pod under the new deployer (both required-index and preferred-index).
    workload, new_pod = _create_pod(
        monkeypatch,
        None,
        policy="kdp",
        materials=_nvidia_materials(),
        resources={"nvidia.com/devices": "0,1"},
    )

    # Simulate an existing running Pod created by an older gpustack-runtime
    # that only wrote preferred-index and had no required-index annotation.
    legacy_pod = copy.deepcopy(new_pod)
    legacy_pod.metadata.uid = "legacy-uid"
    legacy_pod.metadata.annotations.pop(
        "device.gpustack.ai/accelerator.required-index",
    )
    assert (
        legacy_pod.metadata.annotations[
            "device.gpustack.ai/accelerator.preferred-index"
        ]
        == "0,1"
    )
    assert equal_pods(legacy_pod, new_pod) is True

    calls: list[str] = []

    class _ExistingPodCoreV1Api:
        def __init__(self, client=None):
            pass

        def read_namespaced_pod(self, name, namespace):
            calls.append("read")
            return legacy_pod

        def delete_namespaced_pod(self, **kwargs):
            calls.append("delete")
            msg = "existing Pod must not be deleted on upgrade"
            raise AssertionError(msg)

        def create_namespaced_pod(self, **kwargs):
            calls.append("create")
            msg = "existing Pod must not be recreated on upgrade"
            raise AssertionError(msg)

    monkeypatch.setattr(kubernetes.client, "CoreV1Api", _ExistingPodCoreV1Api)
    deployer = _make_deployer(_nvidia_materials())
    deployer._create_pod(workload, {})

    assert calls == ["read"]


def test_kdp_merges_device_indices_across_multiple_containers(monkeypatch):
    _, pod = _create_pod(
        monkeypatch,
        None,
        policy="kdp",
        materials=_nvidia_materials(),
        containers_resources=[
            {"nvidia.com/devices": "0,1"},
            {"nvidia.com/devices": "1,2"},
        ],
    )

    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-index"]
        == "0,1,2"
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == "0,1,2"
    )


def test_kdp_multi_container_preserves_explicit_caller_annotation(monkeypatch):
    plan_annotations = {
        "device.gpustack.ai/accelerator.required-index": "2",
    }
    workload, pod = _create_pod(
        monkeypatch,
        plan_annotations,
        policy="kdp",
        materials=_nvidia_materials(),
        containers_resources=[
            {"nvidia.com/devices": "0"},
            {"nvidia.com/devices": "1"},
        ],
    )

    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-index"] == "2"
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == "0,1"
    )
    assert workload.annotations == plan_annotations


def test_kdp_omits_required_index_when_sibling_requests_all_or_non_integer(
    monkeypatch,
):
    _, pod_with_all = _create_pod(
        monkeypatch,
        None,
        policy="kdp",
        materials=_nvidia_materials(),
        containers_resources=[
            {"nvidia.com/devices": "0"},
            {"nvidia.com/devices": "all"},
        ],
    )
    assert (
        "device.gpustack.ai/accelerator.required-index"
        not in pod_with_all.metadata.annotations
    )
    assert (
        pod_with_all.metadata.annotations[
            "device.gpustack.ai/accelerator.preferred-index"
        ]
        == "0"
    )

    _, pod_with_uuid = _create_pod(
        monkeypatch,
        None,
        policy="kdp",
        materials=_nvidia_materials(),
        containers_resources=[
            {"nvidia.com/devices": "0"},
            {"nvidia.com/devices": "GPU-1"},
        ],
    )
    assert (
        "device.gpustack.ai/accelerator.required-index"
        not in pod_with_uuid.metadata.annotations
    )
    assert (
        pod_with_uuid.metadata.annotations[
            "device.gpustack.ai/accelerator.preferred-index"
        ]
        == "0,GPU-1"
    )
