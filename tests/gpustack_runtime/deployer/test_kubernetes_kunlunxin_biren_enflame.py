# Covers Kubernetes Env and KDP behavior for Kunlunxin, Biren, and Enflame
# without a live cluster or hardware.
# ruff: noqa: SLF001

from __future__ import annotations as __future_annotations__

import copy
import logging

import kubernetes.client
import kubernetes.client.exceptions
import pytest

from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerEnv,
    ContainerExecution,
    ContainerProfileEnum,
    ContainerResources,
    Deployer,
    OperationError,
)
from gpustack_runtime.deployer.kubernetes import (
    KubernetesDeployer,
    KubernetesWorkloadPlan,
    _upsert_env_var,
    equal_containers,
    equal_pods,
)
from gpustack_runtime.detector import Device, ManufacturerEnum


def _fake_core_and_node_apis(
    monkeypatch,
    *,
    existing_runtime_classes: set[str] | None = None,
    forbidden_runtime_classes: bool = False,
):
    runtime_class_calls: list[str] = []

    class _FakeCoreV1Api:
        def __init__(self, client=None):
            pass

        def read_namespaced_pod(self, name, namespace):
            raise kubernetes.client.exceptions.ApiException(status=404)

        def create_namespaced_pod(self, namespace, body):
            return body

    class _FakeNodeV1Api:
        def __init__(self, client=None):
            pass

        def read_runtime_class(self, name):
            runtime_class_calls.append(name)
            if forbidden_runtime_classes:
                raise kubernetes.client.exceptions.ApiException(
                    status=403,
                    reason="Forbidden",
                )
            if name not in (existing_runtime_classes or set()):
                raise kubernetes.client.exceptions.ApiException(
                    status=404,
                    reason="Not Found",
                )
            return kubernetes.client.V1RuntimeClass(
                metadata=kubernetes.client.V1ObjectMeta(name=name),
                handler=name,
            )

    monkeypatch.setattr(kubernetes.client, "CoreV1Api", _FakeCoreV1Api)
    monkeypatch.setattr(kubernetes.client, "NodeV1Api", _FakeNodeV1Api)
    return runtime_class_calls


def _make_deployer_from_devices(
    monkeypatch,
    devices: list[Device],
    *,
    policy: str,
) -> KubernetesDeployer:
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: devices,
    )
    monkeypatch.setattr(
        "gpustack_runtime.deployer.kubernetes.get_resource_injection_policy",
        lambda *_args, **_kwargs: policy,
    )
    deployer = object.__new__(KubernetesDeployer)
    Deployer.__init__(deployer, "test")
    deployer._client = None
    deployer._node_name = None
    deployer._image_pull_secret = None
    deployer._mutate_create_pod = lambda pod: pod
    deployer._resource_injection_policy = policy
    deployer._runtime_uuid_values_allowed = policy != "kdp"
    deployer._materials = None
    deployer._materials_cache = {}
    deployer._materials_locks = {
        "env": deployer._materials_lock,
        "kdp": deployer._materials_lock,
    }
    return deployer


def _create_pod(
    monkeypatch,
    devices: list[Device],
    resources: dict[str, str],
    *,
    policy: str = "env",
    privileged: bool = False,
    declared_envs: list[ContainerEnv] | None = None,
    existing_runtime_classes: set[str] | None = None,
    forbidden_runtime_classes: bool = False,
) -> tuple[kubernetes.client.V1Pod, list[str]]:
    runtime_class_calls = _fake_core_and_node_apis(
        monkeypatch,
        existing_runtime_classes=existing_runtime_classes,
        forbidden_runtime_classes=forbidden_runtime_classes,
    )
    deployer = _make_deployer_from_devices(monkeypatch, devices, policy=policy)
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
                execution=ContainerExecution(privileged=privileged),
                envs=declared_envs,
                resources=c_res,
            ),
        ],
    )
    workload.validate_and_default()
    pod = deployer._create_pod(workload, {})
    return pod, runtime_class_calls


def _kunlunxin_devices(*, sparse: bool = False) -> list[Device]:
    indices = (2, 5) if sparse else (0, 1)
    return [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=idx,
            name="P800",
            uuid=f"XPU-{idx:04d}",
            appendix={"minor_number": idx},
        )
        for idx in indices
    ]


def _biren_devices() -> list[Device]:
    return [
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=0,
            name="BR104",
            uuid="GPU-biren-0000",
            appendix={"node_id": 0},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=1,
            name="BR104",
            uuid="GPU-biren-0001",
            appendix={"node_id": 3},
        ),
    ]


def _enflame_devices(*, sparse: bool = False) -> list[Device]:
    pairs = ((2, 2), (5, 5)) if sparse else ((0, 2), (1, 5))
    return [
        Device(
            manufacturer=ManufacturerEnum.ENFLAME,
            index=idx,
            name="S60",
            uuid=f"GCU-{idx:04d}",
            appendix={"minor_number": minor},
        )
        for idx, minor in pairs
    ]


@pytest.mark.parametrize(
    "resource_key",
    ["kunlunxin.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_kunlunxin_unprivileged_env_subset_raises_operation_error(
    monkeypatch,
    resource_key,
):
    with pytest.raises(OperationError) as exc_info:
        _create_pod(
            monkeypatch,
            _kunlunxin_devices(),
            {resource_key: "0"},
            policy="env",
            privileged=False,
        )

    msg = str(exc_info.value)
    assert "Kunlunxin" in msg
    assert "kunlunxin.com/xpu" in msg
    assert "GPUSTACK_RUNTIME_KUBERNETES_RESOURCE_INJECTION_POLICY=KDP" in msg
    assert "privileged" in msg
    assert f"(requested {resource_key}=0)" in msg


@pytest.mark.parametrize(
    "resource_key",
    ["birentech.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_biren_unprivileged_env_subset_raises_operation_error(
    monkeypatch,
    resource_key,
):
    with pytest.raises(OperationError) as exc_info:
        _create_pod(
            monkeypatch,
            _biren_devices(),
            {resource_key: "0"},
            policy="env",
            privileged=False,
        )

    msg = str(exc_info.value)
    assert "Biren" in msg
    assert "birentech.com/gpu" in msg
    assert "GPUSTACK_RUNTIME_KUBERNETES_RESOURCE_INJECTION_POLICY=KDP" in msg
    assert "privileged" in msg
    assert f"(requested {resource_key}=0)" in msg


def test_kunlunxin_privileged_env_subset_deduplicates_and_aligns_sparse_indices(
    monkeypatch,
):
    # Sparse physical indices (PHYSICAL_INDEX_PRIORITY=1): index 2 -> ordinal 0,
    # index 5 -> ordinal 1. Caller-declared XPU_VISIBLE_DEVICES is also upserted
    # in place so container.env never contains duplicate V1EnvVar entries.
    pod, rc_calls = _create_pod(
        monkeypatch,
        _kunlunxin_devices(sparse=True),
        {"kunlunxin.com/devices": "5"},
        policy="env",
        privileged=True,
        declared_envs=[ContainerEnv(name="XPU_VISIBLE_DEVICES", value="0")],
    )

    container = pod.spec.containers[0]
    xpu_envs = [e for e in container.env if e.name == "XPU_VISIBLE_DEVICES"]
    assert len(xpu_envs) == 1
    assert xpu_envs[0].value == "1"
    assert xpu_envs[0].value_from is None
    assert equal_containers(container, copy.deepcopy(container))
    assert equal_pods(pod, copy.deepcopy(pod))
    assert pod.spec.runtime_class_name is None
    assert not rc_calls


def test_kunlunxin_env_all_sets_privileged_and_single_env(monkeypatch):
    pod, rc_calls = _create_pod(
        monkeypatch,
        _kunlunxin_devices(sparse=True),
        {"kunlunxin.com/devices": "all"},
        policy="env",
        privileged=False,
        declared_envs=[ContainerEnv(name="XPU_VISIBLE_DEVICES", value="0")],
    )

    container = pod.spec.containers[0]
    assert container.security_context.privileged is True
    xpu_envs = [e for e in container.env if e.name == "XPU_VISIBLE_DEVICES"]
    assert len(xpu_envs) == 1
    assert xpu_envs[0].value == "0,1"
    assert equal_containers(container, copy.deepcopy(container))
    assert pod.spec.runtime_class_name is None
    assert not rc_calls


def test_biren_privileged_env_subset_sets_phy_cards_and_supa_visible_devices(
    monkeypatch,
):
    pod, rc_calls = _create_pod(
        monkeypatch,
        _biren_devices(),
        {"birentech.com/devices": "1"},
        policy="env",
        privileged=True,
        declared_envs=[
            ContainerEnv(name="BR_PHY_CARDS", value="card_0"),
            ContainerEnv(name="SUPA_VISIBLE_DEVICES", value="0"),
        ],
    )

    container = pod.spec.containers[0]
    phy_envs = [e for e in container.env if e.name == "BR_PHY_CARDS"]
    supa_envs = [e for e in container.env if e.name == "SUPA_VISIBLE_DEVICES"]
    assert len(phy_envs) == 1
    assert phy_envs[0].value == "card_0,card_3"
    assert len(supa_envs) == 1
    assert supa_envs[0].value == "1"
    assert equal_containers(container, copy.deepcopy(container))
    assert pod.spec.runtime_class_name is None
    assert not rc_calls


def test_biren_env_all_sets_phy_cards_and_privileged(monkeypatch):
    pod, rc_calls = _create_pod(
        monkeypatch,
        _biren_devices(),
        {"birentech.com/devices": "all"},
        policy="env",
        privileged=False,
    )

    container = pod.spec.containers[0]
    assert container.security_context.privileged is True
    envs_by_name = {e.name: e.value for e in container.env}
    assert envs_by_name["BR_PHY_CARDS"] == "card_0,card_3"
    assert "SUPA_VISIBLE_DEVICES" not in envs_by_name
    assert pod.spec.runtime_class_name is None
    assert not rc_calls


def test_enflame_unprivileged_env_subset_sets_minor_and_resolves_runtime_class(
    monkeypatch,
):
    pod, rc_calls = _create_pod(
        monkeypatch,
        _enflame_devices(),
        {"enflame.com/devices": "0"},
        policy="env",
        privileged=False,
        existing_runtime_classes={"enflame"},
    )

    container = pod.spec.containers[0]
    assert container.security_context.privileged is False
    envs_by_name = {e.name: e.value for e in container.env}
    assert envs_by_name["ENFLAME_VISIBLE_DEVICES"] == "2"
    assert "TOPS_VISIBLE_DEVICES" not in envs_by_name
    assert pod.spec.runtime_class_name == "enflame"
    assert rc_calls == ["enflame"]


def test_enflame_privileged_env_subset_sets_tops_visible_devices_and_runtime_class(
    monkeypatch,
):
    pod, rc_calls = _create_pod(
        monkeypatch,
        _enflame_devices(sparse=True),
        {"enflame.com/devices": "5"},
        policy="env",
        privileged=True,
        existing_runtime_classes={"enflame"},
    )

    container = pod.spec.containers[0]
    assert container.security_context.privileged is True
    envs_by_name = {e.name: e.value for e in container.env}
    assert envs_by_name["ENFLAME_VISIBLE_DEVICES"] == "2,5"
    assert envs_by_name["TOPS_VISIBLE_DEVICES"] == "1"
    assert pod.spec.runtime_class_name == "enflame"
    assert rc_calls == ["enflame"]


@pytest.mark.parametrize(
    "devices_fn, resource_key, expected_kdp_key, expected_rc",
    [
        (_kunlunxin_devices, "kunlunxin.com/devices", "kunlunxin.com/xpu.shared", None),
        (_biren_devices, "birentech.com/devices", "birentech.com/gpu.shared", None),
        (_enflame_devices, "enflame.com/devices", "enflame.com/gcu.shared", "enflame"),
    ],
    ids=["kunlunxin", "biren", "enflame"],
)
def test_kdp_requests_quantity_annotations_and_runtime_class(
    monkeypatch,
    devices_fn,
    resource_key,
    expected_kdp_key,
    expected_rc,
):
    pod, rc_calls = _create_pod(
        monkeypatch,
        devices_fn(),
        {resource_key: "0,1"},
        policy="kdp",
        privileged=True,
        existing_runtime_classes={"enflame"},
    )

    container = pod.spec.containers[0]
    assert container.security_context.privileged is False
    assert container.resources.requests == {expected_kdp_key: "2"}
    assert container.resources.limits == {expected_kdp_key: "2"}
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == "0,1"
    )
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.required-index"]
        == "0,1"
    )
    assert pod.spec.runtime_class_name == expected_rc
    assert rc_calls == ([expected_rc] if expected_rc else [])


def test_biren_kdp_non_integer_token_suppresses_required_index(monkeypatch, caplog):
    with caplog.at_level(logging.WARNING):
        pod, rc_calls = _create_pod(
            monkeypatch,
            _biren_devices(),
            {"birentech.com/devices": "card_0"},
            policy="kdp",
            existing_runtime_classes={"enflame"},
        )

    container = pod.spec.containers[0]
    assert container.resources.requests == {"birentech.com/gpu.shared": "1"}
    assert (
        pod.metadata.annotations["device.gpustack.ai/accelerator.preferred-index"]
        == "card_0"
    )
    assert (
        "device.gpustack.ai/accelerator.required-index" not in pod.metadata.annotations
    )
    assert "Suppressing strict placement (required-index)" in caplog.text
    assert "card_0" in caplog.text
    assert pod.spec.runtime_class_name is None
    assert not rc_calls


def test_upsert_env_var_updates_in_place_and_clears_value_from():
    env_list = [
        kubernetes.client.V1EnvVar(name="KEEP", value="yes"),
        kubernetes.client.V1EnvVar(
            name="XPU_VISIBLE_DEVICES",
            value_from=kubernetes.client.V1EnvVarSource(
                field_ref=kubernetes.client.V1ObjectFieldSelector(
                    field_path="metadata.name",
                ),
            ),
        ),
    ]

    _upsert_env_var(env_list, "XPU_VISIBLE_DEVICES", "0,1")
    _upsert_env_var(env_list, "NEW_VAR", "val")

    assert [(e.name, e.value, e.value_from) for e in env_list] == [
        ("KEEP", "yes", None),
        ("XPU_VISIBLE_DEVICES", "0,1", None),
        ("NEW_VAR", "val", None),
    ]


def test_enflame_env_all_resolves_runtime_class(monkeypatch):
    pod, rc_calls = _create_pod(
        monkeypatch,
        _enflame_devices(),
        {"enflame.com/devices": "all"},
        policy="env",
        privileged=False,
        existing_runtime_classes={"enflame"},
    )

    container = pod.spec.containers[0]
    assert container.security_context.privileged is True
    envs_by_name = {e.name: e.value for e in container.env}
    assert envs_by_name["ENFLAME_VISIBLE_DEVICES"] == "2,5"
    assert pod.spec.runtime_class_name == "enflame"
    assert rc_calls == ["enflame"]
