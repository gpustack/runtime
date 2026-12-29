# ruff: noqa: S106, SLF001
import docker
import pytest

from gpustack_runtime.deployer import (
    AcceleratorInjection,
    AcceleratorInjectionDevice,
    Container,
    ContainerEnv,
    ContainerMount,
    ContainerMountModeEnum,
    ContainerMountVolume,
    OperationError,
)
from gpustack_runtime.deployer.docker import DockerDeployer


def _container(injection):
    return Container(
        image="ubuntu:24.04",
        name="run",
        envs=[ContainerEnv(name="USER_ENV", value="1")],
        accelerator_injection=injection,
    )


def test_docker_deployer_consumes_formal_accelerator_injection():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        envs=(ContainerEnv(name="NVIDIA_VISIBLE_DEVICES", value="GPU-1"),),
        mounts=(
            ContainerMount(
                path="/usr/local/vgpu/libvgpu.so",
                mode=ContainerMountModeEnum.ROX,
                volume=ContainerMountVolume(host_path="/opt/vgpu/libvgpu.so"),
            ),
        ),
        runtime="nvidia",
    )
    options = {"environment": {"USER_ENV": "1"}}

    DockerDeployer._append_accelerator_injection(options, _container(injection))

    assert options["environment"]["NVIDIA_VISIBLE_DEVICES"] == "GPU-1"
    assert options["runtime"] == "nvidia"
    assert options["mounts"][0]["Target"] == "/usr/local/vgpu/libvgpu.so"


def test_docker_deployer_rejects_provider_environment_override():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        envs=(ContainerEnv(name="USER_ENV", value="provider"),),
    )

    with pytest.raises(OperationError, match="conflicts"):
        DockerDeployer._append_accelerator_injection(
            {"environment": {"USER_ENV": "user"}},
            _container(injection),
        )


def test_docker_deployer_rejects_existing_mount_target_conflict():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        envs=(ContainerEnv(name="NVIDIA_VISIBLE_DEVICES", value="GPU-1"),),
        mounts=(
            ContainerMount(
                path="/opt/vgpu",
                volume=ContainerMountVolume(host_path="/host/provider"),
            ),
        ),
    )
    existing = docker.types.Mount(type="bind", source="/host/user", target="/opt/vgpu")

    with pytest.raises(OperationError, match="mount conflicts"):
        DockerDeployer._append_accelerator_injection(
            {"mounts": [existing]},
            _container(injection),
        )


def test_docker_deployer_rejects_parent_mount_overlap():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        envs=(ContainerEnv(name="NVIDIA_VISIBLE_DEVICES", value="GPU-1"),),
        mounts=(
            ContainerMount(
                path="/dev/nvidia0",
                volume=ContainerMountVolume(host_path="/host/provider"),
            ),
        ),
    )

    with pytest.raises(OperationError, match="mount conflicts"):
        DockerDeployer._append_accelerator_injection(
            {
                "mounts": [
                    docker.types.Mount(type="bind", source="/host/user", target="/dev"),
                ],
            },
            _container(injection),
        )


def test_docker_deployer_rejects_mount_device_cross_domain_overlap():
    mount_injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        envs=(ContainerEnv(name="VISIBLE", value="GPU-1"),),
        mounts=(
            ContainerMount(
                path="/dev",
                volume=ContainerMountVolume(host_path="/host/provider"),
            ),
        ),
    )
    with pytest.raises(OperationError, match="mount conflicts"):
        DockerDeployer._append_accelerator_injection(
            {"devices": ["/dev/nvidia0:/dev/nvidia0:rwm"]},
            _container(mount_injection),
        )

    device_injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        channel="device_nodes",
        devices=(
            AcceleratorInjectionDevice(
                host_path="/dev/nvidia0",
                container_path="/dev/nvidia0",
            ),
        ),
    )
    with pytest.raises(OperationError, match="device conflicts"):
        DockerDeployer._append_accelerator_injection(
            {
                "mounts": [
                    docker.types.Mount(type="bind", source="/host/user", target="/dev"),
                ],
            },
            _container(device_injection),
        )


def test_docker_deployer_treats_rwo_injection_mount_as_read_only():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        envs=(ContainerEnv(name="NVIDIA_VISIBLE_DEVICES", value="GPU-1"),),
        mounts=(
            ContainerMount(
                path="/opt/vgpu",
                mode=ContainerMountModeEnum.RWO,
                volume=ContainerMountVolume(host_path="/host/provider"),
            ),
        ),
    )

    options = {"environment": {}}
    DockerDeployer._append_accelerator_injection(options, _container(injection))

    assert options["mounts"][0]["ReadOnly"] is True


def test_docker_deployer_parses_two_part_device_permissions_for_conflicts():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        channel="device_nodes",
        devices=(
            AcceleratorInjectionDevice(
                host_path="/dev/nvidia0",
                container_path="/dev/nvidia0",
            ),
        ),
    )

    with pytest.raises(OperationError, match="device conflicts"):
        DockerDeployer._append_accelerator_injection(
            {"devices": ["/dev/nvidia0:rwm"]},
            _container(injection),
        )


def test_docker_deployer_accepts_same_environment_value_from_resource_mapping():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        envs=(ContainerEnv(name="NVIDIA_VISIBLE_DEVICES", value="GPU-1"),),
    )
    options = {"environment": {"NVIDIA_VISIBLE_DEVICES": "GPU-1"}}

    DockerDeployer._append_accelerator_injection(options, _container(injection))

    assert options["environment"]["NVIDIA_VISIBLE_DEVICES"] == "GPU-1"


def test_docker_deployer_adds_cdi_device_request():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        channel="cdi",
        cdi_devices=("nvidia.com/gpu=GPU-1",),
    )
    options = {"environment": {}}

    DockerDeployer._append_accelerator_injection(options, _container(injection))

    assert options["device_requests"][0].driver == "cdi"
    assert options["device_requests"][0].device_ids == ["nvidia.com/gpu=GPU-1"]


def test_docker_deployer_rejects_conflicting_existing_cdi_request():
    injection = AcceleratorInjection(
        allocation_id="allocation-1",
        generation=1,
        token="token-1",
        channel="cdi",
        cdi_devices=("nvidia.com/gpu=GPU-1",),
    )
    existing = docker.types.DeviceRequest(
        driver="cdi",
        count=0,
        device_ids=["nvidia.com/gpu=GPU-1"],
    )

    with pytest.raises(OperationError, match="CDI device conflicts"):
        DockerDeployer._append_accelerator_injection(
            {"device_requests": [existing]},
            _container(injection),
        )


def test_accelerator_injection_channels_reject_stray_payloads():
    with pytest.raises(ValueError, match="envs require"):
        AcceleratorInjection(
            allocation_id="allocation-1",
            generation=1,
            token="token-1",
            channel="device_nodes",
            devices=(
                AcceleratorInjectionDevice(
                    host_path="/dev/nvidia0",
                    container_path="/dev/nvidia0",
                ),
            ),
            envs=(ContainerEnv(name="STRAY", value="1"),),
        )

    with pytest.raises(ValueError, match="devices require"):
        AcceleratorInjection(
            allocation_id="allocation-1",
            generation=1,
            token="token-1",
            channel="envvar",
            envs=(ContainerEnv(name="VISIBLE", value="GPU-1"),),
            devices=(
                AcceleratorInjectionDevice(
                    host_path="/dev/nvidia0",
                    container_path="/dev/nvidia0",
                ),
            ),
        )


def test_accelerator_injection_rejects_unsafe_paths_and_duplicates():
    with pytest.raises(ValueError, match="must be absolute"):
        AcceleratorInjectionDevice(
            host_path="/dev/../etc/passwd",
            container_path="/dev/nvidia0",
        )

    with pytest.raises(ValueError, match="env names must be unique"):
        AcceleratorInjection(
            allocation_id="allocation-1",
            generation=1,
            token="token-1",
            envs=(
                ContainerEnv(name="VISIBLE", value="GPU-1"),
                ContainerEnv(name="VISIBLE", value="GPU-2"),
            ),
        )

    with pytest.raises(ValueError, match="mounts require"):
        AcceleratorInjection(
            allocation_id="allocation-1",
            generation=1,
            token="token-1",
            envs=(ContainerEnv(name="VISIBLE", value="GPU-1"),),
            mounts=(
                ContainerMount(path="/var/lib/injection-target", volume="ephemeral"),
            ),
        )
