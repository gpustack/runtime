# ruff: noqa: SLF001

from __future__ import annotations as __future_annotations__

import inspect
from types import SimpleNamespace
from unittest.mock import MagicMock

import kubernetes.client
import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer import (
    Container,
    ContainerCapabilities,
    ContainerExecution,
    ContainerResources,
    KubernetesDeployer,
    KubernetesResourceInjectionPolicyEnum,
    KubernetesWorkloadPlan,
    create_workload,
)
from gpustack_runtime.deployer.kubernetes import equal_containers
from gpustack_runtime.detector import Device, ManufacturerEnum


@pytest.fixture
def k8s_cluster(monkeypatch):
    monkeypatch.setattr(KubernetesDeployer, "is_supported", staticmethod(lambda: True))
    monkeypatch.setattr(KubernetesDeployer, "_get_client", staticmethod(lambda: None))
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME", "node-a")
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_ASYNC", False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_CORRECT_RUNNER_IMAGE", False)
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_KUBERNETES_RESOURCE_INJECTION_POLICY",
        "Auto",
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_RUNTIME_VISIBLE_DEVICES_VALUE_UUID",
        {"NVIDIA_VISIBLE_DEVICES"},
    )
    devices = [
        Device(
            manufacturer=ManufacturerEnum.NVIDIA,
            index=i,
            uuid=f"GPU-{i}",
            appendix={},
        )
        for i in range(4)
    ]
    detect = MagicMock(return_value=devices)
    monkeypatch.setattr("gpustack_runtime.deployer.__types__.detect_devices", detect)
    worker = kubernetes.client.V1Pod(
        metadata=kubernetes.client.V1ObjectMeta(name="worker", namespace="default"),
        spec=kubernetes.client.V1PodSpec(
            runtime_class_name="nvidia",
            containers=[kubernetes.client.V1Container(name="default")],
        ),
    )
    monkeypatch.setattr(KubernetesDeployer, "_find_self_pod", lambda _self: worker)

    core = MagicMock()
    core.list_node.return_value = kubernetes.client.V1NodeList(
        items=[
            kubernetes.client.V1Node(
                metadata=kubernetes.client.V1ObjectMeta(name="node-a"),
                status=kubernetes.client.V1NodeStatus(
                    allocatable={
                        "nvidia.com/gpu.shared": "4",
                        "device.gpustack.ai/rdma": "4",
                        "device.gpustack.ai/rdma.shared": "256",
                    },
                ),
            ),
        ],
    )
    core.read_namespaced_pod.side_effect = kubernetes.client.ApiException(status=404)
    pods: dict[str, kubernetes.client.V1Pod] = {}

    def create_pod(namespace, body):
        assert namespace == "default"
        pods[body.metadata.name] = body
        return body

    core.create_namespaced_pod.side_effect = create_pod
    monkeypatch.setattr(kubernetes.client, "CoreV1Api", lambda _client: core)
    monkeypatch.setattr(kubernetes.client, "NodeV1Api", lambda _client: MagicMock())
    deployer = KubernetesDeployer()
    monkeypatch.setattr("gpustack_runtime.deployer._DEPLOYERS", [deployer])
    return SimpleNamespace(
        deployer=deployer,
        core=core,
        pods=pods,
    )


def _gpu_plan(
    *,
    name: str = "rdma-test",
    policy: KubernetesResourceInjectionPolicyEnum | str | None = None,
    privileged: bool = True,
    rdma: bool = True,
    resources: dict | None = None,
    capabilities: ContainerCapabilities | None = None,
) -> KubernetesWorkloadPlan:
    res = None
    if resources is not None:
        res = ContainerResources()
        res.update(resources)
    return KubernetesWorkloadPlan(
        name=name,
        namespace="default",
        resource_injection_policy=policy,
        containers=[
            Container(
                name="default",
                image="vllm/vllm-openai:latest",
                execution=ContainerExecution(
                    privileged=privileged,
                    capabilities=capabilities,
                ),
                resources=res,
                rdma=rdma,
            ),
        ],
    )


@pytest.mark.parametrize(
    "policy",
    [
        KubernetesResourceInjectionPolicyEnum.AUTO,
        KubernetesResourceInjectionPolicyEnum.KDP,
    ],
)
def test_k8s_kdp_and_auto_inject_all_rdma_endpoints_and_ipc_lock_with_single_probe(
    k8s_cluster,
    policy,
):
    plan = _gpu_plan(
        name="kdp-rdma",
        policy=policy,
        privileged=True,
        rdma=True,
        resources={"nvidia.com/devices": "0"},
    )
    create_workload(plan)

    container = k8s_cluster.pods["kdp-rdma"].spec.containers[0]
    assert container.resources.requests["device.gpustack.ai/rdma.shared"] == "4"
    assert container.resources.limits["device.gpustack.ai/rdma.shared"] == "4"
    assert container.security_context.privileged is False
    assert container.security_context.allow_privilege_escalation is False
    assert container.security_context.capabilities.add == ["IPC_LOCK"]
    assert container.security_context.capabilities.drop is None
    assert k8s_cluster.core.list_node.call_count == 1


@pytest.mark.parametrize(
    "allocatable, expected_count",
    [
        (
            {
                "nvidia.com/gpu.shared": "4",
                "device.gpustack.ai/rdma.shared": "128",
            },
            "2",
        ),
        (
            {
                "nvidia.com/gpu.shared": "4",
                "device.gpustack.ai/rdma": "2",
                "device.gpustack.ai/rdma.shared": "128",
            },
            "2",
        ),
        (
            {
                "nvidia.com/gpu.shared": "4",
                "device.gpustack.ai/rdma.shared": "32",
            },
            "1",
        ),
        (
            {
                "nvidia.com/gpu.shared": "4",
                "device.gpustack.ai/rdma": "8",
                "device.gpustack.ai/rdma.shared": "4",
            },
            "4",
        ),
    ],
)
def test_k8s_rdma_shared_count_derivation(k8s_cluster, allocatable, expected_count):
    k8s_cluster.core.list_node.return_value.items[0].status.allocatable = allocatable

    create_workload(
        _gpu_plan(
            name="rdma-count",
            policy=KubernetesResourceInjectionPolicyEnum.KDP,
            resources={"nvidia.com/devices": "0"},
        ),
    )

    container = k8s_cluster.pods["rdma-count"].spec.containers[0]
    assert (
        container.resources.requests["device.gpustack.ai/rdma.shared"] == expected_count
    )
    assert (
        container.resources.limits["device.gpustack.ai/rdma.shared"] == expected_count
    )
    assert container.security_context.capabilities.add == ["IPC_LOCK"]


@pytest.mark.parametrize(
    "node_list_setup",
    [
        "no_rdma",
        "zero_shared",
        "sriov_only",
        "empty_nodes",
        "forbidden_403",
    ],
)
def test_k8s_rdma_absent_or_unreadable_skips_resources_and_ipc_lock(
    k8s_cluster,
    node_list_setup,
):
    if node_list_setup == "no_rdma":
        k8s_cluster.core.list_node.return_value.items[0].status.allocatable = {
            "nvidia.com/gpu.shared": "4",
        }
    elif node_list_setup == "zero_shared":
        k8s_cluster.core.list_node.return_value.items[0].status.allocatable = {
            "nvidia.com/gpu.shared": "4",
            "device.gpustack.ai/rdma": "4",
            "device.gpustack.ai/rdma.shared": "0",
        }
    elif node_list_setup == "sriov_only":
        k8s_cluster.core.list_node.return_value.items[0].status.allocatable = {
            "nvidia.com/gpu.shared": "4",
            "device.gpustack.ai/rdma.partitioned": "8",
        }
    elif node_list_setup == "empty_nodes":
        k8s_cluster.core.list_node.return_value = kubernetes.client.V1NodeList(items=[])
    elif node_list_setup == "forbidden_403":
        k8s_cluster.core.list_node.side_effect = kubernetes.client.ApiException(
            status=403,
            reason="Forbidden",
        )

    create_workload(
        _gpu_plan(
            name="no-rdma",
            policy=KubernetesResourceInjectionPolicyEnum.KDP,
            resources={"nvidia.com/devices": "0"},
        ),
    )

    container = k8s_cluster.pods["no-rdma"].spec.containers[0]
    assert "device.gpustack.ai/rdma.shared" not in container.resources.requests
    assert "device.gpustack.ai/rdma.shared" not in container.resources.limits
    assert container.security_context.privileged is False
    assert container.security_context.allow_privilege_escalation is False
    assert container.security_context.capabilities is None


def test_k8s_vgpu_slice_preserves_isolation_dedups_caps_and_does_not_mutate_caller(
    k8s_cluster,
):
    caller_caps = ContainerCapabilities(add=["NET_RAW", "CAP_IPC_LOCK"])
    plan = _gpu_plan(
        name="vgpu-rdma",
        policy=KubernetesResourceInjectionPolicyEnum.KDP,
        privileged=True,
        rdma=True,
        resources={"nvidia.com/gpu.sliced": "1"},
        capabilities=caller_caps,
    )
    create_workload(plan)

    container = k8s_cluster.pods["vgpu-rdma"].spec.containers[0]
    assert container.resources.requests == {
        "nvidia.com/gpu.sliced": "1",
        "device.gpustack.ai/rdma.shared": "4",
    }
    assert container.resources.limits == {
        "nvidia.com/gpu.sliced": "1",
        "device.gpustack.ai/rdma.shared": "4",
    }
    assert container.security_context.privileged is False
    assert container.security_context.allow_privilege_escalation is False
    assert container.security_context.capabilities.add == ["NET_RAW", "CAP_IPC_LOCK"]
    assert container.security_context.capabilities.drop is None
    assert caller_caps.add == ["NET_RAW", "CAP_IPC_LOCK"]


def test_k8s_multi_container_pod_injects_rdma_only_on_opted_in_container(k8s_cluster):
    run_res = ContainerResources()
    run_res["nvidia.com/devices"] = "0"
    sidecar_res = ContainerResources()
    sidecar_res["cpu"] = 1

    plan = KubernetesWorkloadPlan(
        name="multi-rdma",
        namespace="default",
        resource_injection_policy=KubernetesResourceInjectionPolicyEnum.AUTO,
        containers=[
            Container(
                name="default",
                image="vllm/vllm-openai:latest",
                execution=ContainerExecution(privileged=True),
                resources=run_res,
                rdma=True,
            ),
            Container(
                name="ray-head",
                image="vllm/vllm-openai:latest",
                execution=ContainerExecution(privileged=False),
                resources=sidecar_res,
                rdma=False,
            ),
        ],
    )
    create_workload(plan)

    containers = {c.name: c for c in k8s_cluster.pods["multi-rdma"].spec.containers}
    assert (
        containers["default"].resources.requests["device.gpustack.ai/rdma.shared"]
        == "4"
    )
    assert containers["default"].security_context.capabilities.add == ["IPC_LOCK"]
    assert (
        "device.gpustack.ai/rdma.shared"
        not in containers["ray-head"].resources.requests
    )
    assert containers["ray-head"].security_context.capabilities is None
    assert k8s_cluster.core.list_node.call_count == 1


@pytest.mark.parametrize(
    "resources",
    [
        None,
        {"cpu": 2, "memory": "8Gi"},
    ],
)
def test_k8s_non_privileged_rdma_container_under_env_policy_injects_rdma(
    k8s_cluster,
    resources,
):
    plan = _gpu_plan(
        name="cache-rdma",
        policy=KubernetesResourceInjectionPolicyEnum.ENV,
        privileged=False,
        rdma=True,
        resources=resources,
    )
    create_workload(plan)

    container = k8s_cluster.pods["cache-rdma"].spec.containers[0]
    assert container.resources.requests["device.gpustack.ai/rdma.shared"] == "4"
    assert container.resources.limits["device.gpustack.ai/rdma.shared"] == "4"
    assert container.security_context.privileged is False
    assert container.security_context.allow_privilege_escalation is False
    assert container.security_context.capabilities.add == ["IPC_LOCK"]
    assert k8s_cluster.core.list_node.call_count == 1


def test_k8s_env_privileged_gpu_container_stays_untouched_and_never_probes(k8s_cluster):
    plan = _gpu_plan(
        name="env-gpu",
        policy=KubernetesResourceInjectionPolicyEnum.ENV,
        privileged=True,
        rdma=True,
        resources={"nvidia.com/devices": "0"},
    )
    create_workload(plan)

    container = k8s_cluster.pods["env-gpu"].spec.containers[0]
    assert container.security_context.privileged is True
    assert container.security_context.allow_privilege_escalation is True
    assert container.security_context.capabilities is None
    assert container.resources.requests is None
    assert container.resources.limits is None
    assert k8s_cluster.core.list_node.call_count == 0


@pytest.mark.parametrize(
    "resource_key",
    [
        "device.gpustack.ai/rdma.shared",
        "device.gpustack.ai/rdma",
        "device.gpustack.ai/rdma.partitioned",
    ],
)
def test_k8s_rdma_respects_user_declared_rdma_resources(k8s_cluster, resource_key):
    plan = _gpu_plan(
        name="user-rdma",
        policy=KubernetesResourceInjectionPolicyEnum.KDP,
        privileged=False,
        rdma=True,
        resources={resource_key: "1"},
    )
    create_workload(plan)

    container = k8s_cluster.pods["user-rdma"].spec.containers[0]
    assert container.resources.requests == {resource_key: "1"}
    assert container.resources.limits == {resource_key: "1"}
    assert container.security_context.capabilities.add == ["IPC_LOCK"]


def test_k8s_rdma_without_execution_or_resources(k8s_cluster):
    plan = KubernetesWorkloadPlan(
        name="bare-rdma",
        namespace="default",
        resource_injection_policy=KubernetesResourceInjectionPolicyEnum.KDP,
        containers=[
            Container(
                name="default",
                image="vllm/vllm-openai:latest",
                execution=None,
                resources=None,
                rdma=True,
            ),
        ],
    )
    create_workload(plan)

    container = k8s_cluster.pods["bare-rdma"].spec.containers[0]
    assert container.resources.requests == {"device.gpustack.ai/rdma.shared": "4"}
    assert container.resources.limits == {"device.gpustack.ai/rdma.shared": "4"}
    assert container.security_context.privileged is False
    assert container.security_context.allow_privilege_escalation is False
    assert container.security_context.capabilities.add == ["IPC_LOCK"]
    assert container.security_context.capabilities.drop is None


def test_k8s_rdma_equal_containers_idempotency(k8s_cluster):
    plan = _gpu_plan(
        name="idem-rdma",
        policy=KubernetesResourceInjectionPolicyEnum.KDP,
        privileged=True,
        rdma=True,
        resources={"nvidia.com/devices": "0"},
    )
    create_workload(plan)

    created = k8s_cluster.pods["idem-rdma"].spec.containers[0]
    api_server_copy = kubernetes.client.V1Container(
        name=created.name,
        image=created.image,
        image_pull_policy=created.image_pull_policy,
        env=list(created.env or []),
        resources=kubernetes.client.V1ResourceRequirements(
            requests={
                "nvidia.com/gpu.shared": "1",
                "device.gpustack.ai/rdma.shared": "4",
            },
            limits={
                "nvidia.com/gpu.shared": "1",
                "device.gpustack.ai/rdma.shared": "4",
            },
        ),
        security_context=kubernetes.client.V1SecurityContext(
            privileged=False,
            allow_privilege_escalation=False,
            read_only_root_filesystem=False,
            capabilities=kubernetes.client.V1Capabilities(
                add=["IPC_LOCK"],
                drop=None,
            ),
        ),
    )
    assert equal_containers(created, api_server_copy) is True

    changed_count = kubernetes.client.V1Container(
        name=created.name,
        image=created.image,
        image_pull_policy=created.image_pull_policy,
        env=list(created.env or []),
        resources=kubernetes.client.V1ResourceRequirements(
            requests={
                "nvidia.com/gpu.shared": "1",
                "device.gpustack.ai/rdma.shared": "2",
            },
            limits={
                "nvidia.com/gpu.shared": "1",
                "device.gpustack.ai/rdma.shared": "2",
            },
        ),
        security_context=kubernetes.client.V1SecurityContext(
            privileged=False,
            allow_privilege_escalation=False,
            read_only_root_filesystem=False,
            capabilities=kubernetes.client.V1Capabilities(
                add=["IPC_LOCK"],
                drop=None,
            ),
        ),
    )
    assert equal_containers(created, changed_count) is False


def test_k8s_direct_create_pod_honors_workload_policy_override(k8s_cluster):
    plan = _gpu_plan(
        name="direct-env",
        policy=KubernetesResourceInjectionPolicyEnum.ENV,
        privileged=True,
        rdma=True,
        resources={"nvidia.com/devices": "0"},
    )
    plan.validate_and_default()
    k8s_cluster.deployer._prepare_mirrored_deployment()
    k8s_cluster.deployer._resource_injection_policy = "env"
    k8s_cluster.deployer._runtime_uuid_values_allowed = True
    k8s_cluster.deployer._get_materials()
    k8s_cluster.core.list_node.reset_mock()

    # Clear the pre-resolved policy to exercise _create_pod's fallback resolution.
    k8s_cluster.deployer._resource_injection_policy = None
    k8s_cluster.deployer._create_pod(plan, {})

    container = k8s_cluster.pods["direct-env"].spec.containers[0]
    assert container.security_context.privileged is True
    assert container.resources.requests is None
    assert {e.name for e in container.env} >= {
        "NVIDIA_VISIBLE_DEVICES",
        "CUDA_VISIBLE_DEVICES",
    }
    assert k8s_cluster.core.list_node.call_count == 0


def test_k8s_append_rdma_options_preserves_existing_resource_claims(k8s_cluster):
    claim = kubernetes.client.V1ResourceClaim(name="gpu-claim")
    k_container = kubernetes.client.V1Container(
        name="default",
        image="vllm/vllm-openai:latest",
        resources=kubernetes.client.V1ResourceRequirements(
            claims=[claim],
            requests={"cpu": "2"},
            limits={"cpu": "2"},
        ),
        security_context=kubernetes.client.V1SecurityContext(privileged=False),
    )
    c = Container(
        name="default",
        image="vllm/vllm-openai:latest",
        rdma=True,
    )
    k8s_cluster.deployer._probed_node_allocatable = {
        "device.gpustack.ai/rdma": "4",
        "device.gpustack.ai/rdma.shared": "256",
    }

    k8s_cluster.deployer._append_rdma_options(k_container, c)

    assert k_container.resources.claims == [claim]
    assert k_container.resources.requests == {
        "cpu": "2",
        "device.gpustack.ai/rdma.shared": "4",
    }
    assert k_container.resources.limits == {
        "cpu": "2",
        "device.gpustack.ai/rdma.shared": "4",
    }
    assert k_container.security_context.capabilities.add == ["IPC_LOCK"]


def test_kubernetes_private_hook_signatures():
    assert tuple(
        inspect.signature(KubernetesDeployer._prepare_mirrored_deployment).parameters,
    ) == ("self",)
    assert tuple(
        inspect.signature(KubernetesDeployer._create_ephemeral_configmaps).parameters,
    ) == ("self", "workload")
    assert tuple(
        inspect.signature(KubernetesDeployer._create_pod).parameters,
    ) == ("self", "workload", "ephemeral_filename_mapping")
