# ruff: noqa: SLF001

from __future__ import annotations as __future_annotations__

import inspect
from types import SimpleNamespace
from typing import TYPE_CHECKING

import docker.errors
import docker.types
import podman.errors
import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer.__patches__ import patch_render_payload
from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerCapabilities,
    ContainerExecution,
    ContainerResources,
    Deployer,
    DevicesMaterial,
)
from gpustack_runtime.deployer.docker import DockerDeployer, DockerWorkloadPlan
from gpustack_runtime.deployer.podman import (
    _PODMAN_RLIM_INFINITY,
    PodmanDeployer,
    PodmanWorkloadPlan,
)
from gpustack_runtime.detector import ManufacturerEnum

if TYPE_CHECKING:
    from pathlib import Path


def _make_host_root(tmp_path: Path, *, with_infiniband: bool) -> Path:
    root = tmp_path / "host"
    for marker in ("etc", "proc", "usr"):
        (root / marker).mkdir(parents=True)
    if with_infiniband:
        (root / "dev" / "infiniband").mkdir(parents=True)
    return root


def _nvidia_materials() -> dict[str, DevicesMaterial]:
    return {
        "NVIDIA_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.NVIDIA,
            runtime_env="NVIDIA_VISIBLE_DEVICES",
            backend_env=["CUDA_VISIBLE_DEVICES"],
            cdi="nvidia.com/gpu",
            runtime_values={"0": "0"},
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


def _make_self_container(
    *,
    devices: list[dict] | None = None,
    cap_add: list[str] | None = None,
    cap_drop: list[str] | None = None,
    group_add: list[str] | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        short_id="worker1",
        image=SimpleNamespace(attrs={"Config": {"Env": []}}),
        attrs={
            "Config": {"Env": []},
            "HostConfig": {
                "Devices": devices or [],
                "CapAdd": cap_add,
                "CapDrop": cap_drop,
                "GroupAdd": group_add,
            },
            "Mounts": [],
        },
    )


def _create_docker_container(
    container: Container,
    monkeypatch,
    *,
    self_container: SimpleNamespace | None = None,
    materials: dict[str, DevicesMaterial] | None = None,
) -> dict:
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
        "Env",
    )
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
    created: list[dict] = []
    deployer = _deployer(DockerDeployer, materials or {})
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(docker.errors.NotFound, created),
    )
    deployer._get_image = lambda *_args, **_kwargs: container.image
    if self_container is not None:
        deployer._mutate_create_options = None
        deployer._find_self_container = lambda: self_container
        deployer._prepare_mirrored_deployment()
    else:
        deployer._mutate_create_options = lambda opts: opts

    workload = DockerWorkloadPlan(name="test", containers=[container])
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))
    return created[0]


def _create_podman_container(
    container: Container,
    monkeypatch,
    *,
    self_container: SimpleNamespace | None = None,
    materials: dict[str, DevicesMaterial] | None = None,
) -> dict:
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_PODMAN_CDI_SPECS_GENERATE", False)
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
    created: list[dict] = []
    deployer = _deployer(PodmanDeployer, materials or {})
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(podman.errors.NotFound, created),
    )
    deployer._get_image = lambda *_args, **_kwargs: container.image
    if self_container is not None:
        deployer._mutate_create_options = None
        deployer._find_self_container = lambda: self_container
        deployer._prepare_mirrored_deployment()
    else:
        deployer._mutate_create_options = lambda opts: opts

    workload = PodmanWorkloadPlan(name="test", containers=[container])
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))
    return created[0]


def test_docker_rdma_injects_device_capability_ulimit_and_merges_mirrored(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path, with_infiniband=True)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    caps = ContainerCapabilities(add=None, drop=None)
    container = Container(
        name="default",
        image="vllm/vllm-openai:latest",
        execution=ContainerExecution(privileged=False, capabilities=caps),
        rdma=True,
    )
    self_container = _make_self_container(
        devices=[
            {
                "PathOnHost": "/dev/infiniband",
                "PathInContainer": "/dev/infiniband/",
                "CgroupPermissions": "rwm",
            },
            {
                "PathOnHost": "/dev/fuse",
                "PathInContainer": "/dev/fuse",
                "CgroupPermissions": "rwm",
            },
        ],
        cap_add=["NET_ADMIN", "CAP_IPC_LOCK"],
        cap_drop=["MKNOD"],
    )

    opts = _create_docker_container(
        container,
        monkeypatch,
        self_container=self_container,
    )

    assert opts["devices"] == [
        "/dev/infiniband:/dev/infiniband:rwm",
        "/dev/fuse:/dev/fuse:rwm",
    ]
    assert opts["cap_add"] == ["IPC_LOCK", "NET_ADMIN"]
    assert opts["cap_drop"] == ["MKNOD"]
    assert opts["ulimits"] == [docker.types.Ulimit(name="memlock", soft=-1, hard=-1)]
    assert caps.add is None
    assert caps.drop is None


def test_podman_rdma_injects_device_preserves_cdi_and_renders_r_limits(
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path, with_infiniband=True)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    caps = ContainerCapabilities(add=None, drop=None)
    res = ContainerResources()
    res["nvidia.com/devices"] = "0"
    container = Container(
        name="default",
        image="vllm/vllm-openai:latest",
        execution=ContainerExecution(privileged=False, capabilities=caps),
        resources=res,
        rdma=True,
    )
    self_container = _make_self_container(
        devices=[
            {
                "PathOnHost": "/dev/infiniband",
                "PathInContainer": "/dev/infiniband",
                "CgroupPermissions": "rwm",
            },
            {
                "PathOnHost": "/dev/fuse",
                "PathInContainer": "/dev/fuse",
                "CgroupPermissions": "rwm",
            },
        ],
        cap_add=["NET_ADMIN"],
        cap_drop=["MKNOD"],
    )

    opts = _create_podman_container(
        container,
        monkeypatch,
        self_container=self_container,
        materials=_nvidia_materials(),
    )

    assert opts["devices"] == [
        "nvidia.com/gpu=0",
        "/dev/infiniband:/dev/infiniband:rwm",
        "/dev/fuse:/dev/fuse:rwm",
    ]
    assert opts["cap_add"] == ["IPC_LOCK", "NET_ADMIN"]
    assert opts["cap_drop"] == ["MKNOD"]
    assert opts["ulimits"] == [
        {
            "Name": "memlock",
            "Soft": _PODMAN_RLIM_INFINITY,
            "Hard": _PODMAN_RLIM_INFINITY,
        },
    ]

    payload = patch_render_payload(
        {
            "image": opts["image"],
            "devices": list(opts["devices"]),
            "cap_add": list(opts["cap_add"]),
            "cap_drop": list(opts["cap_drop"]),
            "ulimits": list(opts["ulimits"]),
        },
    )
    assert payload["r_limits"] == [
        {
            "type": "memlock",
            "hard": _PODMAN_RLIM_INFINITY,
            "soft": _PODMAN_RLIM_INFINITY,
        },
    ]
    assert payload["devices"] == [
        {"path": "nvidia.com/gpu=0"},
        {"path": "/dev/infiniband:/dev/infiniband:rwm"},
        {"path": "/dev/fuse:/dev/fuse:rwm"},
    ]


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_rdma_without_host_infiniband_skips_device_keeps_cap_and_ulimit(
    runtime,
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path, with_infiniband=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    container = Container(
        name="default",
        image="vllm/vllm-openai:latest",
        rdma=True,
    )
    opts = (
        _create_docker_container(container, monkeypatch)
        if runtime == "docker"
        else _create_podman_container(container, monkeypatch)
    )

    assert "devices" not in opts
    assert opts["cap_add"] == ["IPC_LOCK"]
    if runtime == "docker":
        assert opts["ulimits"] == [
            docker.types.Ulimit(name="memlock", soft=-1, hard=-1),
        ]
    else:
        assert opts["ulimits"] == [
            {
                "Name": "memlock",
                "Soft": _PODMAN_RLIM_INFINITY,
                "Hard": _PODMAN_RLIM_INFINITY,
            },
        ]


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_rdma_false_leaves_options_untouched_even_with_host_infiniband(
    runtime,
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path, with_infiniband=True)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    container = Container(
        name="default",
        image="vllm/vllm-openai:latest",
    )
    opts = (
        _create_docker_container(container, monkeypatch)
        if runtime == "docker"
        else _create_podman_container(container, monkeypatch)
    )

    assert "devices" not in opts
    assert "cap_add" not in opts
    assert "ulimits" not in opts


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_rdma_deduplicates_existing_ipc_lock_and_memlock_ulimit(
    runtime,
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path, with_infiniband=True)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    container = Container(
        name="default",
        image="vllm/vllm-openai:latest",
        execution=ContainerExecution(
            capabilities=ContainerCapabilities(add=["CAP_IPC_LOCK"]),
        ),
        rdma=True,
    )
    existing_ulimit = (
        docker.types.Ulimit(name="memlock", soft=1024, hard=1024)
        if runtime == "docker"
        else {"Name": "memlock", "Soft": 1024, "Hard": 1024}
    )
    opts: dict = {
        "devices": ["/dev/infiniband:/dev/infiniband:rwm"],
        "cap_add": ["CAP_IPC_LOCK"],
        "ulimits": [existing_ulimit],
    }
    if runtime == "docker":
        DockerDeployer._append_rdma_options(opts, container)
    else:
        PodmanDeployer._append_rdma_options(opts, container)

    assert opts["devices"] == ["/dev/infiniband:/dev/infiniband:rwm"]
    assert opts["cap_add"] == ["CAP_IPC_LOCK"]
    assert opts["ulimits"] == [existing_ulimit]


@pytest.mark.parametrize("runtime", ["docker", "podman"])
@pytest.mark.parametrize(
    "caller_drop, expected_add",
    [
        (["ALL"], ["IPC_LOCK"]),
        (["CAP_SYS_ADMIN"], ["IPC_LOCK", "NET_ADMIN"]),
    ],
)
def test_mirrored_capabilities_respect_caller_drop_restrictions(
    runtime,
    caller_drop,
    expected_add,
    tmp_path,
    monkeypatch,
):
    host_root = _make_host_root(tmp_path, with_infiniband=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", str(host_root))

    container = Container(
        name="default",
        image="vllm/vllm-openai:latest",
        execution=ContainerExecution(
            privileged=False,
            capabilities=ContainerCapabilities(add=None, drop=list(caller_drop)),
        ),
        rdma=True,
    )
    self_container = _make_self_container(
        cap_add=["SYS_ADMIN", "NET_ADMIN"],
        cap_drop=["CAP_IPC_LOCK", "MKNOD"],
    )

    opts = (
        _create_docker_container(container, monkeypatch, self_container=self_container)
        if runtime == "docker"
        else _create_podman_container(
            container,
            monkeypatch,
            self_container=self_container,
        )
    )

    assert opts["cap_add"] == expected_add
    assert opts["cap_drop"] == [*caller_drop, "MKNOD"]


def test_docker_private_hook_signatures():
    assert tuple(
        inspect.signature(DockerDeployer._prepare_mirrored_deployment).parameters,
    ) == ("self",)
    assert tuple(
        inspect.signature(DockerDeployer._create_pause_container).parameters,
    ) == ("self", "workload")
    assert tuple(
        inspect.signature(DockerDeployer._upload_ephemeral_files).parameters,
    ) == ("c", "container")
