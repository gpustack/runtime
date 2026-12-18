# ruff: noqa: SLF001

from unittest.mock import MagicMock

import kubernetes.client
import kubernetes.client.exceptions
import pytest

from gpustack_runtime.deployer import (
    Container,
    ContainerMount,
    ContainerMountModeEnum,
    ContainerMountVolume,
    ContainerProfileEnum,
    UnsupportedError,
    WorkloadPlan,
)
from gpustack_runtime.deployer.__types__ import Deployer
from gpustack_runtime.deployer.__utils__ import fnv1a_32_hex
from gpustack_runtime.deployer.docker import DockerDeployer, DockerWorkloadPlan
from gpustack_runtime.deployer.kubernetes import (
    KubernetesDeployer,
    KubernetesWorkloadPlan,
)
from gpustack_runtime.deployer.podman import PodmanDeployer, PodmanWorkloadPlan


def _create_k8s_pod(monkeypatch, mounts):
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
        name="test-mounts",
        namespace="default",
        containers=[
            Container(
                name="run",
                image="busybox:1.37",
                profile=ContainerProfileEnum.RUN,
                mounts=mounts,
            ),
        ],
    )
    workload.validate_and_default()
    return deployer._create_pod(workload, {})


def test_container_mount_volume_rejects_empty_and_multiple_sources():
    with pytest.raises(ValueError, match="exactly one"):
        ContainerMountVolume()

    with pytest.raises(ValueError, match="must not be empty"):
        ContainerMountVolume(host_path="   ")

    with pytest.raises(ValueError, match="must not be empty"):
        ContainerMountVolume(claim_name="")

    with pytest.raises(TypeError, match="must be a string"):
        ContainerMountVolume(claim_name=123)  # type: ignore[arg-type]

    with pytest.raises(TypeError, match="must be a string"):
        ContainerMountVolume(host_path=123)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="at most one"):
        ContainerMountVolume(host_path="/host/a", claim_name="pvc-a")

    with pytest.raises(ValueError, match="at most one"):
        ContainerMountVolume(claim_name="pvc-a", ephemeral="tmp")


def test_workload_plan_from_json_rejects_invalid_mount_volume_dicts():
    bad_multi_source = """{
        "name": "bad-plan",
        "containers": [{
            "name": "run",
            "image": "busybox:1.37",
            "mounts": [{
                "path": "/output",
                "volume": {"host_path": "/host/a", "claim_name": "pvc-a"}
            }]
        }]
    }"""
    with pytest.raises(ValueError, match="Invalid container mount volume"):
        WorkloadPlan.from_json(bad_multi_source)

    bad_empty_volume = """{
        "name": "bad-empty",
        "containers": [{
            "name": "run",
            "image": "busybox:1.37",
            "mounts": [{
                "path": "/output",
                "volume": {}
            }]
        }]
    }"""
    with pytest.raises(ValueError, match="Invalid container mount volume"):
        WorkloadPlan.from_json(bad_empty_volume)

    with pytest.raises(ValueError, match="must not be empty"):
        ContainerMount(path="/output", volume="")

    with pytest.raises(ValueError, match="must not be empty"):
        ContainerMount(path="/output", volume="   ")

    bad_empty_str = """{
        "name": "bad-empty-str",
        "containers": [{
            "name": "run",
            "image": "busybox:1.37",
            "mounts": [{
                "path": "/output",
                "volume": ""
            }]
        }]
    }"""
    with pytest.raises(ValueError, match="must not be empty"):
        WorkloadPlan.from_json(bad_empty_str)


def test_container_mount_validate_rejects_post_mutation_dict():
    mount = ContainerMount(path="/output")
    mount.volume = {"host_path": "/host/a", "claim_name": "pvc-a"}  # type: ignore[assignment]
    assert mount.host_path is None
    plan = WorkloadPlan(
        name="mutated",
        labels={},
        containers=[Container(name="run", image="busybox:1.37", mounts=[mount])],
    )
    with pytest.raises(ValueError, match="Invalid container mount volume"):
        plan.validate_and_default()


def test_workload_plan_json_roundtrip_preserves_volume_variants():
    plan = WorkloadPlan(
        name="roundtrip",
        containers=[
            Container(
                name="run",
                image="busybox:1.37",
                mounts=[
                    ContainerMount(path="/same"),
                    ContainerMount(path="/ephemeral", volume="tmp-vol"),
                    ContainerMount(
                        path="/models",
                        volume=ContainerMountVolume(host_path="/host/models"),
                        mode=ContainerMountModeEnum.ROX,
                    ),
                    ContainerMount(
                        path="/output",
                        volume=ContainerMountVolume(claim_name="videos-pvc"),
                        subpath="wan/out",
                    ),
                ],
            ),
        ],
    )

    restored = WorkloadPlan.from_json(plan.to_json())
    restored_mounts = restored.containers[0].mounts
    assert restored_mounts[0].volume is None
    assert restored_mounts[0].host_path == "/same"
    assert restored_mounts[1].volume == "tmp-vol"
    assert restored_mounts[1].ephemeral_volume == "tmp-vol"
    assert restored_mounts[2].volume == ContainerMountVolume(host_path="/host/models")
    assert restored_mounts[2].host_path == "/host/models"
    assert restored_mounts[3].volume == ContainerMountVolume(claim_name="videos-pvc")
    assert restored_mounts[3].claim_name == "videos-pvc"
    assert restored_mounts[3].subpath == "wan/out"


def test_docker_host_mount_and_ephemeral_volume_filtering():
    container = Container(
        name="run",
        image="busybox:1.37",
        mounts=[
            ContainerMount(path="/same/path"),
            ContainerMount(
                path="/models",
                volume=ContainerMountVolume(host_path="/host/models"),
                mode=ContainerMountModeEnum.ROX,
            ),
            ContainerMount(
                path="/scratch",
                volume=ContainerMountVolume(ephemeral="scratch-vol"),
            ),
        ],
    )

    deployer = object.__new__(DockerDeployer)
    deployer._client = MagicMock()
    workload = DockerWorkloadPlan(name="wl", containers=[container])
    mapping = deployer._create_ephemeral_volumes(workload)
    # Only the ephemeral volume should be created, never the host_path volume.
    assert mapping == {"scratch-vol": "wl-scratch-vol"}
    deployer._client.volumes.create.assert_called_once()

    create_options = {}
    DockerDeployer._append_container_mounts(create_options, container, mapping)

    mounts = create_options["mounts"]
    assert len(mounts) == 3
    assert mounts[0]["Type"] == "bind"
    assert mounts[0]["Source"] == "/same/path"
    assert mounts[0]["Target"] == "/same/path"
    assert not mounts[0].get("ReadOnly")

    assert mounts[1]["Type"] == "bind"
    assert mounts[1]["Source"] == "/host/models"
    assert mounts[1]["Target"] == "/models"
    assert mounts[1]["ReadOnly"] is True

    assert mounts[2]["Type"] == "volume"
    assert mounts[2]["Source"] == "wl-scratch-vol"
    assert mounts[2]["Target"] == "/scratch"


def test_docker_rejects_pvc_mount_before_creating_resources(monkeypatch):
    container = Container(
        name="run",
        image="busybox:1.37",
        mounts=[
            ContainerMount(path="/scratch", volume="ephemeral-vol"),
            ContainerMount(
                path="/output",
                volume=ContainerMountVolume(claim_name="shared-pvc"),
            ),
        ],
    )

    plan = DockerWorkloadPlan(name="wl", containers=[container])
    with pytest.raises(UnsupportedError, match="PersistentVolumeClaim"):
        plan.validate_and_default()

    deployer = object.__new__(DockerDeployer)
    Deployer.__init__(deployer, "test")
    deployer._client = MagicMock()
    monkeypatch.setattr(deployer, "is_supported", lambda: True)
    monkeypatch.setattr(deployer, "_prepare_mirrored_deployment", lambda: None)
    create_vols = MagicMock()
    create_pause = MagicMock()
    create_containers = MagicMock()
    monkeypatch.setattr(deployer, "_create_ephemeral_volumes", create_vols)
    monkeypatch.setattr(deployer, "_create_pause_container", create_pause)
    monkeypatch.setattr(deployer, "_create_containers", create_containers)

    with pytest.raises(UnsupportedError, match="PersistentVolumeClaim"):
        deployer._create(WorkloadPlan(name="wl", containers=[container]))

    create_vols.assert_not_called()
    create_pause.assert_not_called()
    create_containers.assert_not_called()

    with pytest.raises(UnsupportedError, match="PersistentVolumeClaim"):
        DockerDeployer._append_container_mounts({}, container, {})


def test_podman_host_mount_and_ephemeral_volume_filtering():
    container = Container(
        name="run",
        image="busybox:1.37",
        mounts=[
            ContainerMount(
                path="/output",
                volume=ContainerMountVolume(host_path="/host/output"),
                mode=ContainerMountModeEnum.RWX,
            ),
            ContainerMount(
                path="/weights",
                volume=ContainerMountVolume(host_path="/host/weights"),
                mode=ContainerMountModeEnum.ROX,
            ),
            ContainerMount(
                path="/ephemeral",
                volume="tmp-vol",
            ),
        ],
    )

    deployer = object.__new__(PodmanDeployer)
    deployer._client = MagicMock()
    workload = PodmanWorkloadPlan(name="wl", containers=[container])
    mapping = deployer._create_ephemeral_volumes(workload)
    assert mapping == {"tmp-vol": "wl-tmp-vol"}

    create_options = {}
    PodmanDeployer._append_container_mounts(create_options, container, mapping)

    mounts = create_options["mounts"]
    assert len(mounts) == 3
    assert mounts[0] == {
        "type": "bind",
        "source": "/host/output",
        "target": "/output",
    }
    assert mounts[1] == {
        "type": "bind",
        "source": "/host/weights",
        "target": "/weights",
        "read_only": True,
    }
    assert mounts[2] == {
        "type": "volume",
        "source": "wl-tmp-vol",
        "target": "/ephemeral",
    }


def test_podman_rejects_pvc_mount_before_creating_resources(monkeypatch):
    container = Container(
        name="run",
        image="busybox:1.37",
        mounts=[
            ContainerMount(path="/scratch", volume="ephemeral-vol"),
            ContainerMount(
                path="/output",
                volume=ContainerMountVolume(claim_name="shared-pvc"),
            ),
        ],
    )

    plan = PodmanWorkloadPlan(name="wl", containers=[container])
    with pytest.raises(UnsupportedError, match="PersistentVolumeClaim"):
        plan.validate_and_default()

    deployer = object.__new__(PodmanDeployer)
    Deployer.__init__(deployer, "test")
    deployer._client = MagicMock()
    monkeypatch.setattr(deployer, "is_supported", lambda: True)
    monkeypatch.setattr(deployer, "_prepare_mirrored_deployment", lambda: None)
    create_vols = MagicMock()
    create_pause = MagicMock()
    create_containers = MagicMock()
    monkeypatch.setattr(deployer, "_create_ephemeral_volumes", create_vols)
    monkeypatch.setattr(deployer, "_create_pause_container", create_pause)
    monkeypatch.setattr(deployer, "_create_containers", create_containers)

    with pytest.raises(UnsupportedError, match="PersistentVolumeClaim"):
        deployer._create(WorkloadPlan(name="wl", containers=[container]))

    create_vols.assert_not_called()
    create_pause.assert_not_called()
    create_containers.assert_not_called()

    with pytest.raises(UnsupportedError, match="PersistentVolumeClaim"):
        PodmanDeployer._append_container_mounts({}, container, {})


def test_kubernetes_host_mount_distinct_source_and_target(monkeypatch):
    pod = _create_k8s_pod(
        monkeypatch,
        [
            ContainerMount(
                path="/container/models",
                volume=ContainerMountVolume(host_path="/host/models"),
                mode=ContainerMountModeEnum.ROX,
            ),
            ContainerMount(
                path="/container/videos",
                volume=ContainerMountVolume(host_path="/host/videos"),
                mode=ContainerMountModeEnum.RWX,
            ),
        ],
    )

    volumes_by_name = {v.name: v for v in pod.spec.volumes}
    volume_mounts = {vm.mount_path: vm for vm in pod.spec.containers[0].volume_mounts}

    ro_vm = volume_mounts["/container/models"]
    assert ro_vm.read_only is True
    ro_vol = volumes_by_name[ro_vm.name]
    assert ro_vol.host_path.path == "/host/models"
    assert ro_vol.host_path.type == "Directory"

    rw_vm = volume_mounts["/container/videos"]
    assert rw_vm.read_only is None
    rw_vol = volumes_by_name[rw_vm.name]
    assert rw_vol.host_path.path == "/host/videos"
    assert rw_vol.host_path.type == "DirectoryOrCreate"


def test_kubernetes_pvc_mount_with_subpath_and_deduplication(monkeypatch):
    pod = _create_k8s_pod(
        monkeypatch,
        [
            ContainerMount(
                path="/models",
                volume=ContainerMountVolume(claim_name="shared-storage"),
                subpath="weights/qwen",
                mode=ContainerMountModeEnum.ROX,
            ),
            ContainerMount(
                path="/outputs",
                volume=ContainerMountVolume(claim_name="shared-storage"),
                subpath="videos/run-1",
                mode=ContainerMountModeEnum.RWX,
            ),
            ContainerMount(
                path="/readonly-only",
                volume=ContainerMountVolume(claim_name="ro-storage"),
                mode=ContainerMountModeEnum.ROX,
            ),
        ],
    )

    pvc_volumes = [v for v in pod.spec.volumes if v.persistent_volume_claim]
    assert len(pvc_volumes) == 2

    volumes_by_name = {v.name: v for v in pvc_volumes}
    volume_mounts = {vm.mount_path: vm for vm in pod.spec.containers[0].volume_mounts}

    models_vm = volume_mounts["/models"]
    outputs_vm = volume_mounts["/outputs"]
    assert models_vm.name == outputs_vm.name
    assert models_vm.sub_path == "weights/qwen"
    assert models_vm.read_only is True
    assert outputs_vm.sub_path == "videos/run-1"
    assert outputs_vm.read_only is None
    # Shared PVC has a writable mount, so volume-level read_only must be cleared.
    shared_vol = volumes_by_name[models_vm.name]
    assert shared_vol.persistent_volume_claim.claim_name == "shared-storage"
    assert shared_vol.persistent_volume_claim.read_only is None

    ro_vm = volume_mounts["/readonly-only"]
    assert ro_vm.sub_path is None
    assert ro_vm.read_only is True
    ro_vol = volumes_by_name[ro_vm.name]
    assert ro_vol.persistent_volume_claim.claim_name == "ro-storage"
    assert ro_vol.persistent_volume_claim.read_only is True


def test_kubernetes_pvc_hash_collision_gets_distinct_volumes(monkeypatch):
    # Both claim names produce the same 32-bit FNV-1a hash (dbbd08de).
    claim_a = "claim-0e12aa526a098f43"
    claim_b = "claim-3fdb2ef6de8fb335"
    pod = _create_k8s_pod(
        monkeypatch,
        [
            ContainerMount(
                path="/mnt/a",
                volume=ContainerMountVolume(claim_name=claim_a),
            ),
            ContainerMount(
                path="/mnt/b",
                volume=ContainerMountVolume(claim_name=claim_b),
            ),
        ],
    )

    pvc_volumes = [v for v in pod.spec.volumes if v.persistent_volume_claim]
    assert len(pvc_volumes) == 2
    volumes_by_name = {v.name: v for v in pvc_volumes}
    volume_mounts = {vm.mount_path: vm for vm in pod.spec.containers[0].volume_mounts}

    vm_a = volume_mounts["/mnt/a"]
    vm_b = volume_mounts["/mnt/b"]
    assert vm_a.name != vm_b.name
    assert volumes_by_name[vm_a.name].persistent_volume_claim.claim_name == claim_a
    assert volumes_by_name[vm_b.name].persistent_volume_claim.claim_name == claim_b


def test_kubernetes_host_path_and_ephemeral_name_collision_stay_distinct(monkeypatch):
    host_dir = "/mnt/models"
    colliding_ephemeral = fnv1a_32_hex(host_dir)
    pod = _create_k8s_pod(
        monkeypatch,
        [
            ContainerMount(path="/scratch", volume=colliding_ephemeral),
            ContainerMount(
                path="/models",
                volume=ContainerMountVolume(host_path=host_dir),
                mode=ContainerMountModeEnum.ROX,
            ),
        ],
    )

    volumes_by_name = {v.name: v for v in pod.spec.volumes}
    volume_mounts = {vm.mount_path: vm for vm in pod.spec.containers[0].volume_mounts}

    scratch_vm = volume_mounts["/scratch"]
    models_vm = volume_mounts["/models"]
    assert scratch_vm.name != models_vm.name
    assert volumes_by_name[scratch_vm.name].empty_dir is not None
    assert volumes_by_name[scratch_vm.name].host_path is None
    assert volumes_by_name[models_vm.name].host_path is not None
    assert volumes_by_name[models_vm.name].host_path.path == host_dir
