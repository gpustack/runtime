# ruff: noqa: SLF001
import logging

import kubernetes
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
    _match_runtime_class,
    _resolve_runtime_class_name,
)
from gpustack_runtime.detector import ManufacturerEnum


@pytest.mark.parametrize(
    "name, resource_key, expected",
    [
        ("base key", "huawei.com/npu", "ascend"),
        ("sliced variant", "huawei.com/npu.sliced", "ascend"),
        ("sliced units variant", "huawei.com/npu.sliced.units", "ascend"),
        ("shared variant", "nvidia.com/gpu.shared", "nvidia"),
        (
            "partitioned variant",
            "nvidia.com/gpu.partitioned.mig-1g.20gb",
            "nvidia",
        ),
        ("enflame base key", "enflame.com/gcu", "enflame"),
        ("enflame shared variant", "enflame.com/gcu.shared", "enflame"),
        ("kunlunxin shared variant", "kunlunxin.com/xpu.shared", ""),
        ("biren shared variant", "birentech.com/gpu.shared", ""),
        ("unmapped base key", "hygon.com/dcu", ""),
        ("unrelated resource", "cpu", ""),
        ("gpustack automap key", "gpustack.ai/devices", ""),
        ("key merely prefixed by a base key", "nvidia.com/gpu-alike", ""),
    ],
)
def test_match_runtime_class(name, resource_key, expected):
    actual = _match_runtime_class(resource_key)
    assert actual == expected, f"case {name} expected {expected}, but got {actual}"


def _pod(
    containers_requests: list[dict | None],
    runtime_class_name: str | None = None,
) -> kubernetes.client.V1Pod:
    containers = []
    for i, requests in enumerate(containers_requests):
        container = kubernetes.client.V1Container(name=f"container-{i}")
        if requests is not None:
            container.resources = kubernetes.client.V1ResourceRequirements(
                requests=requests,
                limits=requests,
            )
        containers.append(container)
    return kubernetes.client.V1Pod(
        spec=kubernetes.client.V1PodSpec(
            containers=containers,
            runtime_class_name=runtime_class_name,
        ),
    )


def _fake_node_api(monkeypatch, existing: set[str], forbidden: bool = False):
    """
    Patch NodeV1Api so that reading a RuntimeClass succeeds for names in
    `existing`, raises 403 when `forbidden`, and 404 otherwise.
    """
    calls = []

    class FakeNodeV1Api:
        def __init__(self, client):
            pass

        def read_runtime_class(self, name):
            calls.append(name)
            if forbidden:
                raise kubernetes.client.exceptions.ApiException(
                    status=403,
                    reason="Forbidden",
                )
            if name not in existing:
                raise kubernetes.client.exceptions.ApiException(
                    status=404,
                    reason="Not Found",
                )
            return kubernetes.client.V1RuntimeClass(
                metadata=kubernetes.client.V1ObjectMeta(name=name),
                handler=name,
            )

    monkeypatch.setattr(kubernetes.client, "NodeV1Api", FakeNodeV1Api)
    return calls


def test_resolve_runtime_class_name_base_key(monkeypatch):
    _fake_node_api(monkeypatch, existing={"nvidia"})
    pod = _pod([{"nvidia.com/gpu": "1"}])

    _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name == "nvidia"


def test_resolve_runtime_class_name_suffixed_family(monkeypatch):
    _fake_node_api(monkeypatch, existing={"ascend"})
    pod = _pod(
        [
            {
                "huawei.com/npu.sliced": "1",
                "huawei.com/npu.sliced.cores-percentage": "30",
                "huawei.com/npu.sliced.memory-percentage": "20",
            },
        ],
    )

    _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name == "ascend"


def test_resolve_runtime_class_name_missing_class(monkeypatch, caplog):
    _fake_node_api(monkeypatch, existing=set())
    pod = _pod([{"huawei.com/npu.sliced": "1"}])

    with caplog.at_level(logging.WARNING):
        _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name is None
    assert "ascend" in caplog.text


def test_resolve_runtime_class_name_forbidden(monkeypatch, caplog):
    _fake_node_api(monkeypatch, existing={"ascend"}, forbidden=True)
    pod = _pod([{"huawei.com/npu.sliced": "1"}])

    with caplog.at_level(logging.WARNING):
        _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name is None
    assert "ascend" in caplog.text
    assert "permission" in caplog.text


def test_resolve_runtime_class_name_never_overwritten(monkeypatch):
    calls = _fake_node_api(monkeypatch, existing={"ascend"})
    pod = _pod([{"huawei.com/npu.sliced": "1"}], runtime_class_name="custom")

    _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name == "custom"
    assert not calls


def test_resolve_runtime_class_name_conflict_keeps_first(monkeypatch, caplog):
    _fake_node_api(monkeypatch, existing={"nvidia", "ascend"})
    pod = _pod(
        [
            {"nvidia.com/gpu": "1"},
            {"huawei.com/npu.sliced": "1"},
        ],
    )

    with caplog.at_level(logging.WARNING):
        _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name == "nvidia"
    assert "ascend" in caplog.text


def test_resolve_runtime_class_name_no_mapped_resources(monkeypatch):
    calls = _fake_node_api(monkeypatch, existing={"nvidia"})
    pod = _pod([{"cpu": "2", "memory": "4Gi"}, None])

    _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name is None
    assert not calls


@pytest.mark.parametrize(
    "existing, forbidden, explicit_rc, expected_rc, expect_calls",
    [
        ({"enflame"}, False, None, "enflame", ["enflame"]),
        (set(), False, None, None, ["enflame"]),
        ({"enflame"}, True, None, None, ["enflame"]),
        ({"enflame"}, False, "custom", "custom", []),
    ],
    ids=["200", "404", "403", "explicit-precedence"],
)
def test_resolve_runtime_class_name_enflame_kdp(
    monkeypatch,
    existing,
    forbidden,
    explicit_rc,
    expected_rc,
    expect_calls,
):
    calls = _fake_node_api(monkeypatch, existing=existing, forbidden=forbidden)
    pod = _pod([{"enflame.com/gcu.shared": "1"}], runtime_class_name=explicit_rc)

    _resolve_runtime_class_name(pod, None)

    assert pod.spec.runtime_class_name == expected_rc
    assert calls == expect_calls


@pytest.mark.parametrize(
    "existing, forbidden, explicit_rc, expected_rc, expect_calls",
    [
        ({"enflame"}, False, None, "enflame", ["enflame"]),
        (set(), False, None, None, ["enflame"]),
        ({"enflame"}, True, None, None, ["enflame"]),
        ({"enflame"}, False, "custom", "custom", []),
    ],
    ids=["200", "404", "403", "explicit-precedence"],
)
def test_resolve_runtime_class_name_extra_resource_keys_positional(
    monkeypatch,
    existing,
    forbidden,
    explicit_rc,
    expected_rc,
    expect_calls,
):
    calls = _fake_node_api(monkeypatch, existing=existing, forbidden=forbidden)
    pod = _pod([{"cpu": "2"}], runtime_class_name=explicit_rc)

    _resolve_runtime_class_name(pod, None, ["enflame.com/gcu"])

    assert pod.spec.runtime_class_name == expected_rc
    assert calls == expect_calls


def test_resolve_runtime_class_name_extra_keys_conflict_keeps_first(
    monkeypatch,
    caplog,
):
    _fake_node_api(monkeypatch, existing={"nvidia", "enflame"})
    pod = _pod([{"nvidia.com/gpu": "1"}])

    with caplog.at_level(logging.WARNING):
        _resolve_runtime_class_name(pod, None, ["enflame.com/gcu"])

    assert pod.spec.runtime_class_name == "nvidia"
    assert "enflame" in caplog.text


def _create_pod_with_runtime_class(
    monkeypatch,
    materials: dict[str, DevicesMaterial],
    resources: dict[str, str],
    *,
    policy: str,
    existing: set[str] | None = None,
    forbidden: bool = False,
    mirrored_runtime_class: str | None = None,
):
    calls = _fake_node_api(
        monkeypatch,
        existing=existing or set(),
        forbidden=forbidden,
    )
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.get_resource_injection_policy",
        lambda *_args, **_kwargs: policy,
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
    deployer._materials = materials
    deployer._client = None
    deployer._node_name = None
    deployer._image_pull_secret = None
    deployer._resource_injection_policy = policy

    def _mutate(pod):
        if mirrored_runtime_class and not pod.spec.runtime_class_name:
            pod.spec.runtime_class_name = mirrored_runtime_class
        return pod

    deployer._mutate_create_pod = _mutate

    c_res = ContainerResources()
    c_res.update(resources)
    workload = KubernetesWorkloadPlan(
        name="test",
        namespace="default",
        containers=[
            Container(
                name="run",
                image="busybox:1.37",
                profile=ContainerProfileEnum.RUN,
                resources=c_res,
            ),
        ],
    )
    workload.validate_and_default()
    pod = deployer._create_pod(workload, {})
    return pod, calls


def _enflame_materials() -> dict[str, DevicesMaterial]:
    return {
        "ENFLAME_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.ENFLAME,
            runtime_env="ENFLAME_VISIBLE_DEVICES",
            backend_env=["TOPS_VISIBLE_DEVICES"],
            cdi="enflame.com/gcu",
            runtime_values={"0": "2", "1": "5"},
            backend_values={"TOPS_VISIBLE_DEVICES": {"0": "0", "1": "1"}},
        ),
    }


@pytest.mark.parametrize(
    "resource_key",
    ["enflame.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
@pytest.mark.parametrize(
    "existing, forbidden, mirrored_rc, expected_rc",
    [
        ({"enflame"}, False, "mirrored", "enflame"),
        (set(), False, None, None),
        (set(), False, "mirrored", "mirrored"),
        ({"enflame"}, True, None, None),
    ],
    ids=["200-beats-mirrored", "404", "404-falls-back-to-mirrored", "403"],
)
def test_enflame_kubernetes_env_resolves_runtime_class(
    monkeypatch,
    resource_key,
    existing,
    forbidden,
    mirrored_rc,
    expected_rc,
):
    pod, calls = _create_pod_with_runtime_class(
        monkeypatch,
        _enflame_materials(),
        {resource_key: "0"},
        policy="env",
        existing=existing,
        forbidden=forbidden,
        mirrored_runtime_class=mirrored_rc,
    )

    assert pod.spec.runtime_class_name == expected_rc
    assert calls == ["enflame"]


@pytest.mark.parametrize(
    "manufacturer, runtime_env, backend_env, cdi, resource_key",
    [
        (
            ManufacturerEnum.NVIDIA,
            "NVIDIA_VISIBLE_DEVICES",
            ["CUDA_VISIBLE_DEVICES"],
            "nvidia.com/gpu",
            "nvidia.com/devices",
        ),
        (
            ManufacturerEnum.AMD,
            "AMD_VISIBLE_DEVICES",
            ["HIP_VISIBLE_DEVICES"],
            "amd.com/gpu",
            "amd.com/devices",
        ),
        (
            ManufacturerEnum.ASCEND,
            "ASCEND_VISIBLE_DEVICES",
            ["ASCEND_RT_VISIBLE_DEVICES"],
            "huawei.com/npu",
            "huawei.com/devices",
        ),
        (
            ManufacturerEnum.CAMBRICON,
            "CAMBRICON_VISIBLE_DEVICES",
            ["MLU_VISIBLE_DEVICES"],
            "cambricon.com/mlu",
            "cambricon.com/devices",
        ),
        (
            ManufacturerEnum.ILUVATAR,
            "IX_VISIBLE_DEVICES",
            ["CUDA_VISIBLE_DEVICES"],
            "iluvatar.com/gpu",
            "iluvatar.ai/devices",
        ),
        (
            ManufacturerEnum.MTHREADS,
            "MTHREADS_VISIBLE_DEVICES",
            ["MUSA_VISIBLE_DEVICES"],
            "mthreads.com/gpu",
            "mthreads.com/devices",
        ),
    ],
    ids=["nvidia", "amd", "ascend", "cambricon", "iluvatar", "mthreads"],
)
def test_existing_mapped_vendors_in_kubernetes_env_do_not_query_runtime_class(
    monkeypatch,
    manufacturer,
    runtime_env,
    backend_env,
    cdi,
    resource_key,
):
    materials = {
        runtime_env: DevicesMaterial(
            manufacturer=manufacturer,
            runtime_env=runtime_env,
            backend_env=backend_env,
            cdi=cdi,
            runtime_values={"0": "0"},
            backend_values={ben: {"0": "0"} for ben in backend_env},
        ),
    }

    pod, calls = _create_pod_with_runtime_class(
        monkeypatch,
        materials,
        {resource_key: "0"},
        policy="env",
        existing={"nvidia", "amd", "ascend", "cambricon", "iluvatar", "mthreads"},
    )

    assert pod.spec.runtime_class_name is None
    assert not calls


@pytest.mark.parametrize(
    "manufacturer, runtime_env, backend_env, cdi, resource_key",
    [
        (
            ManufacturerEnum.KUNLUNXIN,
            "XPU_VISIBLE_DEVICES",
            ["XPU_VISIBLE_DEVICES"],
            "kunlunxin.com/xpu",
            "kunlunxin.com/devices",
        ),
        (
            ManufacturerEnum.BIREN,
            "BR_PHY_CARDS",
            ["SUPA_VISIBLE_DEVICES"],
            "birentech.com/gpu",
            "birentech.com/devices",
        ),
    ],
    ids=["kunlunxin", "biren"],
)
def test_kunlunxin_and_biren_kdp_do_not_query_runtime_class(
    monkeypatch,
    manufacturer,
    runtime_env,
    backend_env,
    cdi,
    resource_key,
):
    materials = {
        runtime_env: DevicesMaterial(
            manufacturer=manufacturer,
            runtime_env=runtime_env,
            backend_env=backend_env,
            cdi=cdi,
            runtime_values={"0": "0"},
            backend_values={ben: {"0": "0"} for ben in backend_env},
        ),
    }

    pod, calls = _create_pod_with_runtime_class(
        monkeypatch,
        materials,
        {resource_key: "0"},
        policy="kdp",
        existing={"enflame", "kunlunxin", "biren"},
    )

    assert pod.spec.runtime_class_name is None
    assert not calls
