from __future__ import annotations as __future_annotations__

# ruff: noqa: SLF001
import copy
import enum
from types import SimpleNamespace

import docker.errors
import podman.errors
import pytest

from gpustack_runtime.deployer import (
    Container,
    ContainerCheck,
    ContainerCheckExecution,
    ContainerEnv,
    ContainerExecution,
    ContainerFile,
    ContainerProfileEnum,
    WorkloadPlan,
)
from gpustack_runtime.deployer.__types__ import Deployer
from gpustack_runtime.deployer.__utils__ import compute_container_spec_hash
from gpustack_runtime.deployer.docker import (
    _LABEL_SPEC_HASH as _DOCKER_LABEL_SPEC_HASH,
)
from gpustack_runtime.deployer.docker import (
    DockerDeployer,
    DockerWorkloadStatus,
)
from gpustack_runtime.deployer.podman import (
    _LABEL_SPEC_HASH as _PODMAN_LABEL_SPEC_HASH,
)
from gpustack_runtime.deployer.podman import (
    PodmanDeployer,
    PodmanWorkloadStatus,
)


class FakeContainer:
    def __init__(
        self,
        *,
        cid: str,
        name: str,
        image: str,
        options: dict,
        events: list[tuple[str, str]],
        store: dict[str, FakeContainer],
        not_found_exc: type[Exception],
    ):
        self.id = cid
        self.name = name
        self.image = image
        self.options = copy.deepcopy(options)
        self.labels = dict(options.get("labels") or {})
        self.status = "created"
        self.attrs = {
            "Created": "2026-01-01T00:00:00Z",
            "State": {"Status": self.status},
        }
        self._events = events
        self._store = store
        self._not_found_exc = not_found_exc
        self.stop_timeouts: list[int] = []

    def start(self):
        self._events.append(("start", self.name))
        self.status = "running"
        self.attrs["State"]["Status"] = "running"

    def restart(self):
        self._events.append(("restart", self.name))
        self.status = "running"
        self.attrs["State"]["Status"] = "running"

    def unpause(self):
        self._events.append(("unpause", self.name))
        self.status = "running"
        self.attrs["State"]["Status"] = "running"

    def stop(self, timeout: int = 10, **_kwargs):
        self._events.append(("stop", self.name))
        self.stop_timeouts.append(timeout)
        self.status = "exited"
        self.attrs["State"]["Status"] = "exited"

    def remove(self, force: bool = False):
        self._events.append(("remove", self.name))
        existing = self._store.get(self.name)
        if existing is None or existing.id != self.id:
            raise self._not_found_exc(self.name)
        del self._store[self.name]


class FakeContainersAPI:
    def __init__(self, not_found_exc: type[Exception]):
        self.store: dict[str, FakeContainer] = {}
        self.events: list[tuple[str, str]] = []
        self._seq = 0
        self._not_found_exc = not_found_exc

    def get(self, name: str) -> FakeContainer:
        if name not in self.store:
            raise self._not_found_exc(name)
        return self.store[name]

    def list(self, *, all: bool = False, filters=None, **_kwargs):  # noqa: A002
        containers = list(self.store.values())
        if not all:
            containers = [c for c in containers if c.status == "running"]
        if not filters:
            return containers

        label_filters: list[str] = []
        if isinstance(filters, dict):
            label_filters = list(filters.get("label") or [])
        elif isinstance(filters, list):
            for entry in filters:
                if isinstance(entry, str) and entry.startswith("label="):
                    label_filters.append(entry[len("label=") :])

        matched = []
        for container in containers:
            ok = True
            for lf in label_filters:
                if "=" in lf:
                    k, v = lf.split("=", 1)
                    if container.labels.get(k) != v:
                        ok = False
                        break
                elif lf not in container.labels:
                    ok = False
                    break
            if ok:
                matched.append(container)
        return matched

    def create(self, *, image, detach=True, **options) -> FakeContainer:
        name = options["name"]
        if name in self.store:
            msg = f"container {name} already exists"
            raise AssertionError(msg)
        self._seq += 1
        cid = f"cid-{self._seq}"
        self.events.append(("create", name))
        container = FakeContainer(
            cid=cid,
            name=name,
            image=str(image),
            options={"detach": detach, **options},
            events=self.events,
            store=self.store,
            not_found_exc=self._not_found_exc,
        )
        self.store[name] = container
        return container


def _make_deployer(runtime: str, monkeypatch):
    if runtime == "docker":
        deployer_cls = DockerDeployer
        not_found_exc = docker.errors.NotFound
    else:
        deployer_cls = PodmanDeployer
        not_found_exc = podman.errors.NotFound

    containers_api = FakeContainersAPI(not_found_exc)
    images_api = SimpleNamespace(get=lambda image: image)
    volumes_api = SimpleNamespace(list=lambda **_kwargs: [])

    deployer = object.__new__(deployer_cls)
    Deployer.__init__(deployer, runtime)
    deployer._materials = {}
    deployer._client = SimpleNamespace(
        containers=containers_api,
        images=images_api,
        volumes=volumes_api,
    )
    deployer._mutate_create_options = lambda opts: opts
    monkeypatch.setattr(deployer, "is_supported", lambda: True)
    monkeypatch.setattr(deployer, "_prepare_mirrored_deployment", lambda: None)
    monkeypatch.setattr(deployer, "_upload_ephemeral_files", lambda _c, _d: None)
    if runtime == "docker":
        monkeypatch.setattr(
            "gpustack_runtime.deployer.docker.warn_incompatible_ascend_ranktable",
            lambda: None,
        )
    return deployer, containers_api


def _plan(
    *,
    name: str = "demo",
    host_network: bool = False,
    host_ipc: bool = False,
    pid_shared: bool = False,
    image: str = "demo:v1",
    command: list[str] | None = None,
    env_val: str = "one",
    file_content: str | None = None,
    teardown: bool = False,
    extra_run: bool = False,
) -> WorkloadPlan:
    files = (
        [ContainerFile(path="/etc/demo/cfg.json", content=file_content)]
        if file_content is not None
        else None
    )
    checks = (
        [
            ContainerCheck(
                delay=0,
                interval=5,
                timeout=3,
                retries=3,
                teardown=True,
                execution=ContainerCheckExecution(command=["true"]),
            ),
        ]
        if teardown
        else None
    )
    containers = [
        Container(
            name="main",
            image=image,
            profile=ContainerProfileEnum.RUN,
            execution=ContainerExecution(command=command, args=["-m", "app"]),
            envs=[ContainerEnv(name="MODE", value=env_val)],
            files=files,
            checks=checks,
        ),
    ]
    if extra_run:
        containers.append(
            Container(
                name="sidecar",
                image="sidecar:v1",
                profile=ContainerProfileEnum.RUN,
            ),
        )
    return WorkloadPlan(
        name=name,
        host_network=host_network,
        host_ipc=host_ipc,
        pid_shared=pid_shared,
        labels={"app": "demo"},
        containers=containers,
    )


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_unchanged_plan_reuses_existing_containers(runtime, monkeypatch):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan())
    first_pause_id = api.store["demo-pause"].id
    first_run_id = api.store["demo-run-0"].id
    api.events.clear()

    deployer._create(_plan())

    assert api.store["demo-pause"].id == first_pause_id
    assert api.store["demo-run-0"].id == first_run_id
    assert api.events == []


@pytest.mark.parametrize("runtime", ["docker", "podman"])
@pytest.mark.parametrize(
    "change",
    [
        {"pid_shared": True},
        {"image": "demo:v2"},
        {"env_val": "two"},
        {"file_content": '{"k": 2}'},
    ],
)
def test_container_field_change_recreates_only_drifted_container(
    runtime,
    change,
    monkeypatch,
):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan(file_content='{"k": 1}'))
    first_pause_id = api.store["demo-pause"].id
    first_run_id = api.store["demo-run-0"].id
    api.events.clear()

    updated = {"file_content": '{"k": 1}', **change}
    deployer._create(_plan(**updated))

    # Pause container stayed untouched while the drifted run container was replaced.
    assert api.store["demo-pause"].id == first_pause_id
    assert api.store["demo-run-0"].id != first_run_id
    assert api.events == [
        ("stop", "demo-run-0"),
        ("remove", "demo-run-0"),
        ("create", "demo-run-0"),
        ("start", "demo-run-0"),
    ]
    if change.get("pid_shared"):
        assert "pid_mode" in api.store["demo-run-0"].options
    if "image" in change:
        assert api.store["demo-run-0"].image == "demo:v2"


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_pause_field_change_recreates_workload_containers_in_order(
    runtime,
    monkeypatch,
):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan(host_network=False, teardown=True))
    first_pause_id = api.store["demo-pause"].id
    first_run_id = api.store["demo-run-0"].id
    first_heal_id = api.store["demo-unhealthy-restart"].id
    api.events.clear()

    deployer._create(_plan(host_network=True, teardown=True))

    new_pause = api.store["demo-pause"]
    new_run = api.store["demo-run-0"]
    new_heal = api.store["demo-unhealthy-restart"]
    assert new_pause.id != first_pause_id
    assert new_run.id != first_run_id
    assert new_heal.id != first_heal_id
    assert new_pause.options["network_mode"] == "host"
    if runtime == "docker":
        assert new_run.options["network_mode"] == f"container:{new_pause.id}"
    else:
        assert new_run.options["network_mode"] == {
            "nsmode": "container",
            "value": new_pause.id,
        }

    # Unhealthy-restart removed first, run drained and removed next, pause removed last.
    assert api.events == [
        ("remove", "demo-unhealthy-restart"),
        ("stop", "demo-run-0"),
        ("remove", "demo-run-0"),
        ("remove", "demo-pause"),
        ("create", "demo-pause"),
        ("create", "demo-run-0"),
        ("create", "demo-unhealthy-restart"),
        ("start", "demo-pause"),
        ("start", "demo-run-0"),
        ("start", "demo-unhealthy-restart"),
    ]


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_legacy_container_without_spec_hash_is_recreated(runtime, monkeypatch):
    deployer, api = _make_deployer(runtime, monkeypatch)
    label_key = (
        _DOCKER_LABEL_SPEC_HASH if runtime == "docker" else _PODMAN_LABEL_SPEC_HASH
    )

    deployer._create(_plan())
    old_run = api.store["demo-run-0"]
    old_run_id = old_run.id
    old_run.labels.pop(label_key)
    api.events.clear()

    deployer._create(_plan())

    assert api.store["demo-run-0"].id != old_run_id
    assert label_key in api.store["demo-run-0"].labels
    assert ("remove", "demo-run-0") in api.events
    assert ("create", "demo-run-0") in api.events


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_removed_container_and_disabled_teardown_are_cleaned_up(runtime, monkeypatch):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan(extra_run=True, teardown=True))
    assert "demo-run-1" in api.store
    assert "demo-unhealthy-restart" in api.store
    api.events.clear()

    deployer._create(_plan(extra_run=False, teardown=False))

    assert "demo-run-1" not in api.store
    assert "demo-unhealthy-restart" not in api.store
    assert "demo-run-0" in api.store
    assert ("remove", "demo-unhealthy-restart") in api.events
    assert ("stop", "demo-run-1") in api.events
    assert ("remove", "demo-run-1") in api.events


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_spec_hash_label_is_filtered_from_status_labels(runtime, monkeypatch):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan())
    status_cls = DockerWorkloadStatus if runtime == "docker" else PodmanWorkloadStatus
    status = status_cls(name="demo", d_containers=list(api.store.values()))

    assert status.labels == {"app": "demo"}


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_empty_command_differs_from_inherited_entrypoint(runtime, monkeypatch):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan(command=None))
    first_run_id = api.store["demo-run-0"].id
    api.events.clear()

    deployer._create(_plan(command=[]))

    assert api.store["demo-run-0"].id != first_run_id
    assert api.store["demo-run-0"].options["entrypoint"] == []
    assert api.events == [
        ("stop", "demo-run-0"),
        ("remove", "demo-run-0"),
        ("create", "demo-run-0"),
        ("start", "demo-run-0"),
    ]


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_drifted_container_suspends_and_restores_unhealthy_restart(
    runtime,
    monkeypatch,
):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan(env_val="one", teardown=True))
    first_pause_id = api.store["demo-pause"].id
    first_run_id = api.store["demo-run-0"].id
    api.events.clear()

    deployer._create(_plan(env_val="two", teardown=True))

    assert api.store["demo-pause"].id == first_pause_id
    assert api.store["demo-run-0"].id != first_run_id
    assert "demo-unhealthy-restart" in api.store
    assert api.events == [
        ("remove", "demo-unhealthy-restart"),
        ("stop", "demo-run-0"),
        ("remove", "demo-run-0"),
        ("create", "demo-run-0"),
        ("create", "demo-unhealthy-restart"),
        ("start", "demo-run-0"),
        ("start", "demo-unhealthy-restart"),
    ]


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_stale_container_drain_suspends_and_restores_unhealthy_restart(
    runtime,
    monkeypatch,
):
    deployer, api = _make_deployer(runtime, monkeypatch)

    deployer._create(_plan(extra_run=True, teardown=True))
    api.events.clear()

    deployer._create(_plan(extra_run=False, teardown=True))

    assert "demo-run-1" not in api.store
    assert "demo-unhealthy-restart" in api.store
    assert api.events == [
        ("remove", "demo-unhealthy-restart"),
        ("stop", "demo-run-1"),
        ("remove", "demo-run-1"),
        ("create", "demo-unhealthy-restart"),
        ("start", "demo-unhealthy-restart"),
    ]


def test_compute_container_spec_hash_is_deterministic_and_sensitive():
    class _BytesEnum(enum.Enum):
        TOKEN = b"abc"

    base = compute_container_spec_hash(
        image="demo:v1",
        create_options={
            "name": "demo-run-0",
            "privileged": False,
            "labels": {"a": "1", "b": "2", _DOCKER_LABEL_SPEC_HASH: "stale"},
            "environment": {"X": "1", "Y": "2"},
        },
        ignored_label=_DOCKER_LABEL_SPEC_HASH,
    )
    reordered = compute_container_spec_hash(
        image="demo:v1",
        create_options={
            "environment": {"Y": "2", "X": "1"},
            "labels": {"b": "2", "a": "1"},
            "name": "demo-run-0",
            "privileged": False,
            "working_dir": None,
        },
        ignored_label=_DOCKER_LABEL_SPEC_HASH,
    )
    flipped_bool = compute_container_spec_hash(
        image="demo:v1",
        create_options={
            "name": "demo-run-0",
            "privileged": True,
            "labels": {"a": "1", "b": "2"},
            "environment": {"X": "1", "Y": "2"},
        },
        ignored_label=_DOCKER_LABEL_SPEC_HASH,
    )
    none_entrypoint = compute_container_spec_hash(
        image="demo:v1",
        create_options={"name": "demo-run-0", "entrypoint": None},
    )
    empty_entrypoint = compute_container_spec_hash(
        image="demo:v1",
        create_options={"name": "demo-run-0", "entrypoint": []},
    )
    enum_wrapped = compute_container_spec_hash(
        image="demo:v1",
        create_options={"name": "demo-run-0"},
        extra=_BytesEnum.TOKEN,
    )
    direct_bytes = compute_container_spec_hash(
        image="demo:v1",
        create_options={"name": "demo-run-0"},
        extra=b"abc",
    )

    assert base == reordered
    assert base != flipped_bool
    assert none_entrypoint != empty_entrypoint
    assert enum_wrapped == direct_bytes
