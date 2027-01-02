# ruff: noqa: SLF001

from types import SimpleNamespace

import docker.errors
import podman.errors
import pytest

from gpustack_runtime import envs
from gpustack_runtime.deployer.__types__ import (
    Container,
    ContainerEnv,
    ContainerExecution,
    ContainerResources,
    Deployer,
    OperationError,
)
from gpustack_runtime.deployer.docker import DockerDeployer, DockerWorkloadPlan
from gpustack_runtime.deployer.podman import PodmanDeployer, PodmanWorkloadPlan
from gpustack_runtime.detector import Device, ManufacturerEnum


def _kunlunxin_devices(*, sparse: bool = False) -> list[Device]:
    if sparse:
        return [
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
    return [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=index,
            name="P800",
            uuid=f"XPU-000{index}",
            appendix={"minor_number": index},
        )
        for index in range(4)
    ]


def _biren_devices(*, sparse: bool = False) -> list[Device]:
    if sparse:
        return [
            Device(
                manufacturer=ManufacturerEnum.BIREN,
                index=2,
                name="BR104",
                uuid="GPU-biren-0002",
                appendix={"node_id": 2},
            ),
            Device(
                manufacturer=ManufacturerEnum.BIREN,
                index=5,
                name="BR104",
                uuid="GPU-biren-0005",
                appendix={"node_id": 5},
            ),
        ]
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
    if sparse:
        return [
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
    return [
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
            appendix={"minor_number": 5},
        ),
    ]


def _container(
    resources: dict[str, str],
    *,
    privileged: bool = False,
    declared_envs: dict[str, str] | None = None,
) -> Container:
    container_resources = ContainerResources()
    container_resources.update(resources)
    return Container(
        name="default",
        image="gpustack/runner:latest",
        execution=ContainerExecution(privileged=privileged),
        envs=[ContainerEnv(name=k, value=v) for k, v in (declared_envs or {}).items()],
        resources=container_resources,
    )


class _FakeContainers:
    def __init__(self, not_found, created: list[dict], self_container=None):
        self._not_found = not_found
        self._created = created
        self._self_container = self_container

    def get(self, name):
        if self._self_container is not None and name == "gpustack-worker":
            return self._self_container
        raise self._not_found(name)

    def create(self, **kwargs):
        self._created.append(kwargs)
        return SimpleNamespace(name=kwargs.get("name"))


def _fake_self_container(
    *,
    mirrored_envs: dict[str, str] | None = None,
    mirrored_runtime: str = "",
):
    env_list = [f"{k}={v}" for k, v in (mirrored_envs or {}).items()]
    return SimpleNamespace(
        short_id="worker123",
        attrs={
            "Config": {"Env": env_list},
            "HostConfig": {
                "Runtime": mirrored_runtime,
                "Devices": [],
                "DeviceRequests": [],
                "CapAdd": None,
                "CapDrop": None,
                "GroupAdd": None,
            },
            "Mounts": [],
        },
        image=SimpleNamespace(attrs={"Config": {"Env": []}}),
    )


def _docker_create_options(
    devices: list[Device],
    container: Container,
    monkeypatch,
    *,
    policy: str = "Env",
    mirrored_envs: dict[str, str] | None = None,
    mirrored_runtime: str = "",
) -> dict:
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: devices,
    )
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY",
        policy,
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DOCKER_CDI_SPECS_GENERATE", False)

    created: list[dict] = []
    self_container = (
        _fake_self_container(
            mirrored_envs=mirrored_envs,
            mirrored_runtime=mirrored_runtime,
        )
        if (mirrored_envs is not None or mirrored_runtime)
        else None
    )
    deployer = object.__new__(DockerDeployer)
    Deployer.__init__(deployer, "test")
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(
            docker.errors.NotFound,
            created,
            self_container=self_container,
        ),
    )
    deployer._get_image = lambda *_args, **_kwargs: container.image
    if self_container is not None:
        monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT", True)
        monkeypatch.setattr(
            envs,
            "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME",
            "gpustack-worker",
        )
        deployer._mutate_create_options = None
        deployer._prepare_mirrored_deployment()
    else:
        deployer._mutate_create_options = lambda opts: opts

    workload = DockerWorkloadPlan(name="test", containers=[container])
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))
    return created[0]


def _podman_create_options(
    devices: list[Device],
    container: Container,
    monkeypatch,
    *,
    mirrored_envs: dict[str, str] | None = None,
    mirrored_runtime: str = "",
) -> dict:
    monkeypatch.setattr(
        "gpustack_runtime.deployer.__types__.detect_devices",
        lambda **_kwargs: devices,
    )
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_PODMAN_CDI_SPECS_GENERATE", False)

    created: list[dict] = []
    self_container = (
        _fake_self_container(
            mirrored_envs=mirrored_envs,
            mirrored_runtime=mirrored_runtime,
        )
        if (mirrored_envs is not None or mirrored_runtime)
        else None
    )
    deployer = object.__new__(PodmanDeployer)
    Deployer.__init__(deployer, "test")
    deployer._client = SimpleNamespace(
        containers=_FakeContainers(
            podman.errors.NotFound,
            created,
            self_container=self_container,
        ),
    )
    deployer._get_image = lambda *_args, **_kwargs: container.image
    if self_container is not None:
        monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT", True)
        monkeypatch.setattr(
            envs,
            "GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME",
            "gpustack-worker",
        )
        deployer._mutate_create_options = None
        deployer._prepare_mirrored_deployment()
    else:
        deployer._mutate_create_options = lambda opts: opts

    workload = PodmanWorkloadPlan(name="test", containers=[container])
    workload.validate_and_default()
    deployer._create_containers(workload, {}, SimpleNamespace(id="pause"))
    return created[0]


def _cdi_device_ids(create_options: dict) -> list[str]:
    if "device_requests" in create_options:
        return [
            dev_id
            for req in create_options["device_requests"]
            for dev_id in (req.get("DeviceIDs") or [])
        ]
    return list(create_options.get("devices") or [])


def _docker_cdi_runner(
    devices: list[Device],
    container: Container,
    monkeypatch,
    *,
    mirrored_envs: dict[str, str] | None = None,
    mirrored_runtime: str = "",
) -> dict:
    return _docker_create_options(
        devices,
        container,
        monkeypatch,
        policy="CDI",
        mirrored_envs=mirrored_envs,
        mirrored_runtime=mirrored_runtime,
    )


_CDI_RUNNERS = pytest.mark.parametrize(
    "runner",
    [_docker_cdi_runner, _podman_create_options],
    ids=["docker-cdi", "podman-cdi"],
)


# ---------------------------------------------------------------------------
# Docker + Env
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "resource_key, requested",
    [
        ("kunlunxin.com/devices", "1,3"),
        ("gpustack.ai/devices", "1,3"),
    ],
    ids=["explicit", "automap"],
)
def test_docker_env_rejects_unprivileged_kunlunxin(
    resource_key,
    requested,
    monkeypatch,
):
    with pytest.raises(OperationError) as exc_info:
        _docker_create_options(
            _kunlunxin_devices(),
            _container({resource_key: requested}),
            monkeypatch,
        )

    message = str(exc_info.value)
    assert "Kunlunxin" in message
    assert "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY=CDI" in message
    assert "privileged" in message
    assert f"(requested {resource_key}={requested})" in message


@pytest.mark.parametrize(
    "resource_key",
    ["kunlunxin.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_docker_env_kunlunxin_privileged_subset_aligned_sparse(
    resource_key,
    monkeypatch,
):
    create_options = _docker_create_options(
        _kunlunxin_devices(sparse=True),
        _container({resource_key: "5"}, privileged=True),
        monkeypatch,
    )

    assert create_options["privileged"] is True
    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == "1"
    assert "runtime" not in create_options


@pytest.mark.parametrize(
    "resource_key",
    ["kunlunxin.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_docker_env_kunlunxin_all(resource_key, monkeypatch):
    create_options = _docker_create_options(
        _kunlunxin_devices(sparse=True),
        _container({resource_key: "all"}),
        monkeypatch,
    )

    assert create_options["privileged"] is True
    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == "0,1"
    assert "runtime" not in create_options


@pytest.mark.parametrize(
    "resource_key, requested",
    [
        ("birentech.com/devices", "0,1"),
        ("gpustack.ai/devices", "0,1"),
    ],
    ids=["explicit", "automap"],
)
def test_docker_env_rejects_unprivileged_biren(
    resource_key,
    requested,
    monkeypatch,
):
    with pytest.raises(OperationError) as exc_info:
        _docker_create_options(
            _biren_devices(),
            _container({resource_key: requested}),
            monkeypatch,
        )

    message = str(exc_info.value)
    assert "Biren" in message
    assert "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY=CDI" in message
    assert "privileged" in message
    assert f"(requested {resource_key}={requested})" in message


@pytest.mark.parametrize(
    "resource_key",
    ["birentech.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_docker_env_biren_privileged_subset(resource_key, monkeypatch):
    create_options = _docker_create_options(
        _biren_devices(),
        _container({resource_key: "0,1"}, privileged=True),
        monkeypatch,
    )

    assert create_options["privileged"] is True
    assert create_options["environment"]["BR_PHY_CARDS"] == "card_0,card_3"
    assert create_options["environment"]["SUPA_VISIBLE_DEVICES"] == "0,1"
    assert "runtime" not in create_options


def test_docker_env_biren_privileged_subset_aligned_sparse(monkeypatch):
    create_options = _docker_create_options(
        _biren_devices(sparse=True),
        _container({"birentech.com/devices": "5"}, privileged=True),
        monkeypatch,
    )

    assert create_options["privileged"] is True
    assert create_options["environment"]["BR_PHY_CARDS"] == "card_2,card_5"
    assert create_options["environment"]["SUPA_VISIBLE_DEVICES"] == "1"


@pytest.mark.parametrize(
    "resource_key",
    ["birentech.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_docker_env_biren_all(resource_key, monkeypatch):
    create_options = _docker_create_options(
        _biren_devices(),
        _container({resource_key: "all"}),
        monkeypatch,
    )

    assert create_options["privileged"] is True
    assert create_options["environment"]["BR_PHY_CARDS"] == "card_0,card_3"
    assert "SUPA_VISIBLE_DEVICES" not in create_options["environment"]
    assert "runtime" not in create_options


@pytest.mark.parametrize(
    "resource_key",
    ["enflame.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_docker_env_enflame_unprivileged_subset_uses_runtime_and_minors(
    resource_key,
    monkeypatch,
):
    create_options = _docker_create_options(
        _enflame_devices(),
        _container({resource_key: "0,1"}),
        monkeypatch,
    )

    assert create_options["runtime"] == "enflame"
    assert create_options["environment"]["ENFLAME_VISIBLE_DEVICES"] == "2,5"
    assert "TOPS_VISIBLE_DEVICES" not in create_options["environment"]


def test_docker_env_enflame_privileged_subset_sets_tops_visible_devices(monkeypatch):
    create_options = _docker_create_options(
        _enflame_devices(sparse=True),
        _container({"enflame.com/devices": "5"}, privileged=True),
        monkeypatch,
    )

    assert create_options["runtime"] == "enflame"
    assert create_options["privileged"] is True
    assert create_options["environment"]["ENFLAME_VISIBLE_DEVICES"] == "2,5"
    assert create_options["environment"]["TOPS_VISIBLE_DEVICES"] == "1"


def test_docker_env_enflame_all(monkeypatch):
    create_options = _docker_create_options(
        _enflame_devices(),
        _container({"enflame.com/devices": "all"}),
        monkeypatch,
    )

    assert create_options["runtime"] == "enflame"
    assert create_options["privileged"] is True
    assert create_options["environment"]["ENFLAME_VISIBLE_DEVICES"] == "2,5"
    assert "TOPS_VISIBLE_DEVICES" not in create_options["environment"]


# ---------------------------------------------------------------------------
# Docker + CDI and Podman + CDI
# ---------------------------------------------------------------------------


@_CDI_RUNNERS
@pytest.mark.parametrize(
    "resource_key",
    ["kunlunxin.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_cdi_kunlunxin_unprivileged_subset_injects_compact_companion_env(
    runner,
    resource_key,
    monkeypatch,
):
    create_options = runner(
        _kunlunxin_devices(),
        _container({resource_key: "1,3"}),
        monkeypatch,
    )

    assert _cdi_device_ids(create_options) == [
        "kunlunxin.com/xpu=1",
        "kunlunxin.com/xpu=3",
    ]
    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == "0,1"


@_CDI_RUNNERS
def test_cdi_kunlunxin_deduplicates_duplicate_request_tokens(runner, monkeypatch):
    create_options = runner(
        _kunlunxin_devices(),
        _container({"kunlunxin.com/devices": "1,3,1"}),
        monkeypatch,
    )

    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == "0,1"


@_CDI_RUNNERS
@pytest.mark.parametrize("declared_value", ["3", ""], ids=["custom", "empty"])
def test_cdi_kunlunxin_preserves_caller_declared_env(
    runner,
    declared_value,
    monkeypatch,
):
    create_options = runner(
        _kunlunxin_devices(),
        _container(
            {"kunlunxin.com/devices": "1,3"},
            declared_envs={"XPU_VISIBLE_DEVICES": declared_value},
        ),
        monkeypatch,
    )

    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == declared_value


@_CDI_RUNNERS
def test_cdi_kunlunxin_mirrored_envs_do_not_override_companion_env(runner, monkeypatch):
    create_options = runner(
        _kunlunxin_devices(),
        _container({"kunlunxin.com/devices": "1,3"}),
        monkeypatch,
        mirrored_envs={"XPU_VISIBLE_DEVICES": "0,1,2,3", "OTHER_ENV": "kept"},
    )

    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == "0,1"
    assert create_options["environment"]["OTHER_ENV"] == "kept"


@_CDI_RUNNERS
def test_cdi_kunlunxin_privileged_and_all_do_not_inject_compact_companion(
    runner,
    monkeypatch,
):
    all_options = runner(
        _kunlunxin_devices(),
        _container({"kunlunxin.com/devices": "all"}),
        monkeypatch,
    )
    assert all_options["privileged"] is True
    assert _cdi_device_ids(all_options) == [
        "kunlunxin.com/xpu=0",
        "kunlunxin.com/xpu=1",
        "kunlunxin.com/xpu=2",
        "kunlunxin.com/xpu=3",
    ]
    assert "XPU_VISIBLE_DEVICES" not in all_options["environment"]

    priv_options = runner(
        _kunlunxin_devices(),
        _container({"kunlunxin.com/devices": "1,3"}, privileged=True),
        monkeypatch,
    )
    assert priv_options["privileged"] is True
    assert priv_options["environment"]["XPU_VISIBLE_DEVICES"] == "1,3"


@_CDI_RUNNERS
@pytest.mark.parametrize(
    "resource_key",
    ["birentech.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_cdi_biren_unprivileged_subset_preserves_order_and_sets_companion_env(
    runner,
    resource_key,
    monkeypatch,
):
    create_options = runner(
        _biren_devices(),
        _container({resource_key: "1,0"}),
        monkeypatch,
    )

    assert _cdi_device_ids(create_options) == [
        "birentech.com/gpu=card_3",
        "birentech.com/gpu=card_0",
    ]
    assert create_options["environment"]["BR_PHY_CARDS"] == "card_3,card_0"


@_CDI_RUNNERS
def test_cdi_biren_unprivileged_uuid_and_duplicate_deduplication(runner, monkeypatch):
    uuid_options = runner(
        _biren_devices(),
        _container({"birentech.com/devices": "GPU-biren-0001"}),
        monkeypatch,
    )
    assert _cdi_device_ids(uuid_options) == ["birentech.com/gpu=card_3"]
    assert uuid_options["environment"]["BR_PHY_CARDS"] == "card_3"

    dup_options = runner(
        _biren_devices(),
        _container({"birentech.com/devices": "1,GPU-biren-0001,0"}),
        monkeypatch,
    )
    assert dup_options["environment"]["BR_PHY_CARDS"] == "card_3,card_0"


@_CDI_RUNNERS
def test_cdi_biren_privileged_and_all_set_companion_env(runner, monkeypatch):
    all_options = runner(
        _biren_devices(),
        _container({"birentech.com/devices": "all"}),
        monkeypatch,
    )
    assert all_options["privileged"] is True
    assert _cdi_device_ids(all_options) == [
        "birentech.com/gpu=card_0",
        "birentech.com/gpu=card_3",
    ]
    assert all_options["environment"]["BR_PHY_CARDS"] == "card_0,card_3"
    assert "SUPA_VISIBLE_DEVICES" not in all_options["environment"]

    priv_options = runner(
        _biren_devices(),
        _container({"birentech.com/devices": "1"}, privileged=True),
        monkeypatch,
    )
    assert priv_options["privileged"] is True
    assert _cdi_device_ids(priv_options) == [
        "birentech.com/gpu=card_0",
        "birentech.com/gpu=card_3",
    ]
    assert priv_options["environment"]["BR_PHY_CARDS"] == "card_0,card_3"
    assert priv_options["environment"]["SUPA_VISIBLE_DEVICES"] == "1"


@_CDI_RUNNERS
@pytest.mark.parametrize("declared_value", ["card_9", ""], ids=["custom", "empty"])
@pytest.mark.parametrize("requested", ["1", "all"], ids=["subset", "all"])
def test_cdi_biren_preserves_caller_declared_env(
    runner,
    declared_value,
    requested,
    monkeypatch,
):
    create_options = runner(
        _biren_devices(),
        _container(
            {"birentech.com/devices": requested},
            declared_envs={"BR_PHY_CARDS": declared_value},
        ),
        monkeypatch,
    )

    assert create_options["environment"]["BR_PHY_CARDS"] == declared_value


@_CDI_RUNNERS
def test_cdi_biren_mirrored_envs_do_not_override_companion_env(runner, monkeypatch):
    create_options = runner(
        _biren_devices(),
        _container({"birentech.com/devices": "1"}),
        monkeypatch,
        mirrored_envs={"BR_PHY_CARDS": "card_0,card_3", "OTHER_ENV": "kept"},
    )

    assert create_options["environment"]["BR_PHY_CARDS"] == "card_3"
    assert create_options["environment"]["OTHER_ENV"] == "kept"


@_CDI_RUNNERS
@pytest.mark.parametrize(
    "resource_key",
    ["enflame.com/devices", "gpustack.ai/devices"],
    ids=["explicit", "automap"],
)
def test_cdi_enflame_injects_minor_and_does_not_force_runtime(
    runner,
    resource_key,
    monkeypatch,
):
    create_options = runner(
        _enflame_devices(),
        _container({resource_key: "0,1"}),
        monkeypatch,
    )

    assert _cdi_device_ids(create_options) == [
        "enflame.com/gcu=2",
        "enflame.com/gcu=5",
    ]
    assert "runtime" not in create_options
    assert "ENFLAME_VISIBLE_DEVICES" not in create_options["environment"]
    assert "TOPS_VISIBLE_DEVICES" not in create_options["environment"]


def test_docker_cdi_enflame_preserves_mirrored_runtime_propagation(monkeypatch):
    create_options = _docker_create_options(
        _enflame_devices(),
        _container({"enflame.com/devices": "0,1"}),
        monkeypatch,
        policy="CDI",
        mirrored_runtime="enflame",
    )

    assert _cdi_device_ids(create_options) == [
        "enflame.com/gcu=2",
        "enflame.com/gcu=5",
    ]
    assert create_options["runtime"] == "enflame"


@_CDI_RUNNERS
def test_cdi_hybrid_kunlunxin_and_biren_computes_companion_envs_per_ren(
    runner,
    monkeypatch,
):
    hybrid_devices = [
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=0,
            name="P800",
            uuid="XPU-0000",
            appendix={"minor_number": 0},
        ),
        Device(
            manufacturer=ManufacturerEnum.KUNLUNXIN,
            index=1,
            name="P800",
            uuid="XPU-0001",
            appendix={"minor_number": 1},
        ),
        Device(
            manufacturer=ManufacturerEnum.BIREN,
            index=0,
            name="BR104",
            uuid="GPU-biren-0000",
            appendix={"node_id": 4},
        ),
    ]
    create_options = runner(
        hybrid_devices,
        _container({"kunlunxin.com/devices": "0,1", "birentech.com/devices": "0"}),
        monkeypatch,
    )

    assert _cdi_device_ids(create_options) == [
        "kunlunxin.com/xpu=0",
        "kunlunxin.com/xpu=1",
        "birentech.com/gpu=card_4",
    ]
    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == "0,1"
    assert create_options["environment"]["BR_PHY_CARDS"] == "card_4"


@_CDI_RUNNERS
def test_cdi_kunlunxin_deduplicates_mixed_index_and_uuid_request(
    runner,
    monkeypatch,
):
    create_options = runner(
        _kunlunxin_devices(),
        _container({"kunlunxin.com/devices": "0,XPU-0000"}),
        monkeypatch,
    )

    assert _cdi_device_ids(create_options) == [
        "kunlunxin.com/xpu=0",
        "kunlunxin.com/xpu=0",
    ]
    assert create_options["environment"]["XPU_VISIBLE_DEVICES"] == "0"


@_CDI_RUNNERS
def test_cdi_biren_value_uuid_keeps_uuid_cdi_and_card_name_companion_env(
    runner,
    monkeypatch,
):
    monkeypatch.setattr(
        envs,
        "GPUSTACK_RUNTIME_DEPLOY_RUNTIME_VISIBLE_DEVICES_VALUE_UUID",
        {"BR_PHY_CARDS"},
    )
    create_options = runner(
        _biren_devices(),
        _container({"birentech.com/devices": "0,1"}),
        monkeypatch,
    )

    assert _cdi_device_ids(create_options) == [
        "birentech.com/gpu=GPU-biren-0000",
        "birentech.com/gpu=GPU-biren-0001",
    ]
    assert create_options["environment"]["BR_PHY_CARDS"] == "card_0,card_3"
