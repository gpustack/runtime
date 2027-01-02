from __future__ import annotations as __future_annotations__

import asyncio
import atexit
import contextlib
import re
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from threading import Lock
from typing import TYPE_CHECKING, Any

from dataclasses_json import dataclass_json

from .. import envs
from ..detector import (
    ManufacturerEnum,
    detect_devices,
    expand_mig_devices,
    group_devices_by_manufacturer,
    manufacturer_to_backend,
)
from ..detector.__utils__ import map_numa_node_to_cpu_affinity
from ..detector.ascend import is_a5_arch_family
from .__utils__ import (
    adjust_image_with_envs,
    correct_runner_image,
    fnv1a_32_hex,
    fnv1a_64_hex,
    is_rfc1123_domain_name,
    safe_json,
    safe_yaml,
    validate_rfc1123_subdomain_name,
)
from .k8s.devicemanager import cdi_kind_to_kdp_resource

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator

_RE_LABEL_VALUE = re.compile(r"^(?!-)[A-Za-z0-9_.-]{0,63}(?<!-)$")
"""
Regex for label values, which must:
    - contain no more than 63 characters
    - contain only alphanumeric characters, '_', '-', or '.'
    - start with an alphanumeric character
    - end with an alphanumeric character
"""


def validate_label_name_segment(segment: str):
    """
    Validate a label name segment.

    Args:
        segment:
            The label name segment to validate.

    Raises:
        ValueError:
            If the label name segment is invalid.

    """
    try:
        validate_rfc1123_subdomain_name(segment)
    except ValueError as e:
        msg = f"Invalid label name segment'{segment}'. "
        raise ValueError(msg) from e


def validate_label_value(value: str):
    """
    Validate a label value.

    Args:
        value:
            The label value to validate.

    Raises:
        ValueError:
            If the label value is invalid.

    """
    if not _RE_LABEL_VALUE.match(value):
        msg = (
            f"Invalid label value '{value}'. "
            "It must contain no more than 63 characters, "
            "contain only alphanumeric characters, '_', '-', or '.', "
            "start with an alphanumeric character, "
            "and end with an alphanumeric character."
        )
        raise ValueError(msg)


class UnsupportedError(Exception):
    """
    Base class for unsupported errors.
    """


class OperationError(Exception):
    """
    Base class for operation errors.
    """


@dataclass
class ContainerCapabilities:
    """
    Capabilities for a container.

    Attributes:
        add (list[str] | None):
            Capabilities to add.
        drop (list[str] | None):
            Capabilities to drop.

    """

    add: list[str] | None = None
    """
    Capabilities to add.
    """
    drop: list[str] | None = None
    """
    Capabilities to drop.
    """


@dataclass
class ContainerSecurity:
    """
    Security context for a container.

    Attributes:
        run_as_user (int | None):
            User ID to run the container as.
        run_as_group (int | None):
            Group ID to run the container as.
        readonly_rootfs (bool):
            Whether the root filesystem is read-only.
        privileged (bool):
            Privileged mode for the container.
        capabilities (ContainerCapabilities | None):
            Capabilities for the container.

    """

    run_as_user: int | None = None
    """
    User ID to run the container as.
    """
    run_as_group: int | None = None
    """
    Group ID to run the container as.
    """
    readonly_rootfs: bool = False
    """
    Whether the root filesystem is read-only.
    """
    privileged: bool = False
    """
    Privileged mode for the container.
    """
    capabilities: ContainerCapabilities | None = None
    """
    Capabilities for the container.
    """


@dataclass
class ContainerExecution(ContainerSecurity):
    """
    Execution for a container.

    Attributes:
        working_dir (str | None):
            Working directory for the container.
        command (list[str] | None):
            Command to run in the container.
        command_script (str | None):
            Command(in form of script) for the container,
            only work if `readonly_rootfs` is False.
            When it is set, it will override the `command` field.
            For example,

            ```
                #!/bin/sh

                echo "Hello, World!"
                exec /path/to/bin "$@"
            ```
        args (list[str] | None):
            Arguments to pass to the command.
        run_as_user (int | None):
            User ID to run the container as.
        run_as_group (int | None):
            Group ID to run the container as.
        readonly_rootfs (bool):
            Whether the root filesystem is read-only.
        privileged (bool):
            Privileged mode for the container.
        capabilities (ContainerCapabilities | None):
            Capabilities for the container.


    """

    working_dir: str | None = None
    """
    Working directory for the container.
    """
    command: list[str] | None = None
    """
    Command to run in the container.
    """
    command_script: str | None = None
    """
    Command(in form of script) for the container,
    only work if `readonly_rootfs` is False.
    When it is set, it will override the `command` field.
    For example,

    ```
        #!/bin/sh

        echo "Hello, World!"
        exec /path/to/bin "$@"
    ```
    """
    args: list[str] | None = None
    """
    Arguments to pass to the command.
    """


@dataclass_json
@dataclass
class ContainerResources(dict[str, float | int | str]):
    """
    Resources for a container.

    Attributes:
        cpu (float | None):
            CPU limit for the container in cores.
        memory (str | int | float | None):
            Memory limit for the container.

    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    @property
    def cpu(self) -> float | None:
        return self.get("cpu", None)

    @cpu.setter
    def cpu(self, value: float | None):
        self["cpu"] = value

    @cpu.deleter
    def cpu(self):
        if "cpu" in self:
            self.pop("cpu")

    @property
    def memory(self) -> str | int | float | None:
        return self.get("memory", None)

    @memory.setter
    def memory(self, value: str | float | None):
        self["memory"] = value

    @memory.deleter
    def memory(self):
        if "memory" in self:
            self.pop("memory")


@dataclass
class ContainerEnv:
    """
    Environment variable for a container.

    Attributes:
        name (str):
            Name of the environment variable.
        value (str):
            Value of the environment variable.

    """

    name: str
    """
    Name of the environment variable.
    """
    value: str
    """
    Value of the environment variable.
    """


@dataclass
class ContainerFile:
    """
    File for a container.

    Attributes:
        path (str):
            Path of the file.
            If `content` is not specified, mount from host.
        mode (int):
            File mounted mode.
        content (str | None):
            Content of the file.

    """

    path: str
    """
    Path of the file.
    If `content` is not specified, mount from host.
    """
    mode: int = 0o644
    """
    File mounted mode.
    """
    content: str | None = None
    """
    Content of the file.
    """


class ContainerMountModeEnum(str, Enum):
    """
    Enum for container mount modes.
    """

    RWO = "ReadWriteOnce"
    """
    Read-write once mode.
    """
    ROX = "ReadOnlyMany"
    """
    Read-only many mode.
    """
    RWX = "ReadWriteMany"
    """
    Read-write many mode.
    """

    def __str__(self):
        return self.value


@dataclass
class ContainerMountVolume:
    """
    Volume source specification for a container mount.

    Exactly one of `host_path`, `claim_name`, or `ephemeral` must be set.

    Attributes:
        host_path (str | None):
            Host directory path to bind-mount when distinct from the container path.
            On Kubernetes, writable (`RWX`) host path mounts use `DirectoryOrCreate`,
            so a mistyped or missing path silently creates an empty root-owned
            directory on the host.
        claim_name (str | None):
            Existing Kubernetes PersistentVolumeClaim name to mount.
            Only supported by the Kubernetes deployer.
        ephemeral (str | None):
            Ephemeral volume name (Docker/Podman managed volume or Kubernetes emptyDir).

    """

    host_path: str | None = None
    """
    Host directory path to bind-mount when distinct from the container path.
    """
    claim_name: str | None = None
    """
    Existing Kubernetes PersistentVolumeClaim name to mount.
    """
    ephemeral: str | None = None
    """
    Ephemeral volume name (Docker/Podman managed volume or Kubernetes emptyDir).
    """

    def __post_init__(self):
        configured = 0
        for field_name, val in (
            ("host_path", self.host_path),
            ("claim_name", self.claim_name),
            ("ephemeral", self.ephemeral),
        ):
            if val is None:
                continue
            if not isinstance(val, str):
                msg = f"ContainerMountVolume.{field_name} must be a string, got {type(val).__name__}."
                raise TypeError(msg)
            if not val.strip():
                msg = f"ContainerMountVolume.{field_name} must not be empty."
                raise ValueError(msg)
            configured += 1
        if configured != 1:
            msg = (
                "ContainerMountVolume requires exactly one of host_path, claim_name, or ephemeral."
                if configured == 0
                else "ContainerMountVolume accepts at most one of host_path, claim_name, or ephemeral."
            )
            raise ValueError(msg)


@dataclass
class ContainerMount:
    """
    Mount for a container.

    Attributes:
        path (str):
            Container target path to mount.
            If `volume` is not specified, mount the same path from the host.
        mode (ContainerMountModeEnum):
            Path mounted mode.
        volume (str | ContainerMountVolume | None):
            Volume source to mount. A string specifies an ephemeral volume name
            (Docker/Podman managed volume or Kubernetes emptyDir); a
            `ContainerMountVolume` specifies a host path, an existing Kubernetes
            PersistentVolumeClaim, or an ephemeral volume.
        subpath (str | None):
            Sub-path of volume or claim to mount. Only honored by the
            Kubernetes deployer; ignored on Docker and Podman.

    """

    path: str
    """
    Container target path to mount.
    If `volume` is not specified, mount the same path from the host.
    """
    mode: ContainerMountModeEnum = ContainerMountModeEnum.RWX
    """
    Path mounted mode.
    """
    volume: str | ContainerMountVolume | None = None
    """
    Volume source to mount.
    """
    subpath: str | None = None
    """
    Sub-path of volume or claim to mount.
    """

    def __post_init__(self):
        self.validate()

    def validate(self):
        """Validate the mount volume source type and constraints."""
        if self.volume is None:
            return
        if isinstance(self.volume, str):
            if not self.volume.strip():
                msg = "Container mount volume name must not be empty."
                raise ValueError(msg)
            return
        if isinstance(self.volume, ContainerMountVolume):
            self.volume.__post_init__()
            return
        if isinstance(self.volume, dict):
            msg = f"Invalid container mount volume specification: {self.volume!r}"
            raise ValueError(msg)  # noqa: TRY004
        msg = f"Unsupported container mount volume type: {type(self.volume).__name__}"
        raise TypeError(msg)

    @property
    def ephemeral_volume(self) -> str | None:
        """Return the ephemeral volume name when this mount uses an ephemeral volume."""
        if isinstance(self.volume, str):
            return self.volume or None
        if isinstance(self.volume, ContainerMountVolume):
            return self.volume.ephemeral or None
        return None

    @property
    def claim_name(self) -> str | None:
        """Return the Kubernetes PVC claim name when this mount targets a PVC."""
        if isinstance(self.volume, ContainerMountVolume):
            return self.volume.claim_name or None
        return None

    @property
    def host_path(self) -> str | None:
        """Return the host source path when this mount binds from the host."""
        if self.volume is None:
            return self.path or None
        if isinstance(self.volume, ContainerMountVolume):
            return self.volume.host_path or None
        return None


class ContainerPortProtocolEnum(str, Enum):
    """
    Enum for container port protocols.
    """

    TCP = "TCP"
    """
    TCP protocol.
    """
    UDP = "UDP"
    """
    UDP protocol.
    """
    SCTP = "SCTP"
    """
    SCTP protocol.
    """

    def __str__(self):
        return self.value


@dataclass
class ContainerPort:
    """
    Port for a container.

    Attributes:
        internal (int):
            Internal port of the container.
        external (int | None):
            External port of the container.
        protocol (ContainerPortProtocolEnum):
            Protocol of the port.

    """

    internal: int
    """
    Internal port of the container.
    If `external` is not specified, expose the same number.
    """
    external: int | None = None
    """
    External port of the container.
    """
    protocol: ContainerPortProtocolEnum = ContainerPortProtocolEnum.TCP
    """
    Protocol of the port.
    """


@dataclass
class ContainerCheckExecution:
    """
    An execution container check.

    Attributes:
        command (list[str]):
            Command to run in the check.

    """

    command: list[str]
    """
    Command to run in the check.
    """


@dataclass
class ContainerCheckTCP:
    """
    An TCP container check.

    Attributes:
        port (int):
            Port to check.
        host (str | None):
            Host to check, defaults to the container loopback address.

    """

    port: int
    """
    Port to check.
    """
    host: str | None = None
    """
    Host to check, defaults to the container loopback address.
    """


@dataclass
class ContainerCheckHTTP:
    """
    An HTTP(s) container check.

    Attributes:
        port (int):
            Port to check.
        host (str | None):
            Host to check, defaults to the container loopback address.
        headers (dict[str, str] | None):
            Headers to include in the request.
        path (str | None):
            Path to check.

    """

    port: int
    """
    Port to check.
    """
    host: str | None = None
    """
    Host to check, defaults to the container loopback address.
    """
    headers: dict[str, str] | None = None
    """
    Headers to include in the request.
    """
    path: str | None = None
    """
    Path to check.
    """


@dataclass
class ContainerCheck:
    """
    Health check for a container.

    Attributes:
        delay (int | None):
            Delay (in seconds) before starting the check.
        interval (int | None):
            Interval (in seconds) between checks.
        timeout (int | None):
            Timeout (in seconds) for each check.
        retries (int | None):
            Number of retries before considering the container unhealthy.
        teardown (bool):
            Teardown the container if the check fails.
        execution (ContainerCheckExecution | None):
            Command execution for the check.
        tcp (ContainerCheckTCP | None):
            TCP execution for the check.
        http (ContainerCheckHTTP | None):
            HTTP execution for the check.
        https (ContainerCheckHTTP | None):
            HTTPS execution for the check.

    """

    delay: int | None
    """
    Delay before starting the check.
    """
    interval: int | None
    """
    Interval between checks.
    """
    timeout: int | None
    """
    Timeout for each check.
    """
    retries: int | None
    """
    Number of retries before considering the container unhealthy.
    """
    teardown: bool = True
    """
    Teardown the container if the check fails.
    """
    execution: ContainerCheckExecution | None = None
    """
    Command execution for the check.
    """
    tcp: ContainerCheckTCP | None = None
    """
    TCP execution for the check.
    """
    http: ContainerCheckHTTP | None = None
    """
    HTTP execution for the check.
    """
    https: ContainerCheckHTTP | None = None
    """
    HTTPS execution for the check.
    """


class ContainerImagePullPolicyEnum(str, Enum):
    """
    Enum for container image pull policies.
    """

    ALWAYS = "Always"
    """
    Always pull the image.
    """
    IF_NOT_PRESENT = "IfNotPresent"
    """
    Pull the image if not present.
    """
    NEVER = "Never"
    """
    Never pull the image.
    """

    def __str__(self):
        return self.value


class ContainerProfileEnum(str, Enum):
    """
    Enum for container profiles.
    """

    RUN = "Run"
    """
    Run profile.
    """
    INIT = "Init"
    """
    Init profile.
    """

    def __str__(self):
        return self.value


class ContainerRestartPolicyEnum(str, Enum):
    """
    Enum for container restart policies.
    """

    ALWAYS = "Always"
    """
    Always restart the container.
    """
    ON_FAILURE = "OnFailure"
    """
    Restart the container on failure.
    """
    NEVER = "Never"
    """
    Never restart the container.
    """

    def __str__(self):
        return self.value


@dataclass
class Container:
    """
    Container specification.

    Attributes:
        image (str):
            Image of the container.
        name (str):
            Name of the container.
        image_pull_policy (ContainerImagePullPolicyEnum):
            Image pull policy of the container.
        profile (ContainerProfileEnum):
            Profile of the container.
        restart_policy (ContainerRestartPolicyEnum | None):
            Restart policy for the container, select from: "Always", "OnFailure", "Never"
            1. Default to "Never" for init containers.
            2. Default to "Always" for run containers.
        execution (ContainerExecution | None):
            Execution specification of the container.
        envs (list[ContainerEnv] | None):
            Environment variables of the container.
        resources (ContainerResources | None):
            Resources specification of the container.
        files (list[ContainerFile] | None):
            Files of the container.
        mounts (list[ContainerMount] | None):
            Mounts of the container.
        ports (list[ContainerPort] | None):
            Ports of the container.
        checks (list[ContainerCheck] | None):
            Health checks of the container.
        rdma (bool):
            Whether to inject RDMA devices and locked-memory capabilities when available.

    """

    image: str
    """
    Image of the container,
    if GPUSTACK_RUNTIME_DEPLOY_CORRECT_RUNNER_IMAGE is enabled,
    a gpustack-runner formatted image will be corrected if possible,
    see `correct_runner_image` for details.
    """
    name: str
    """
    Name of the container.
    """
    image_pull_policy: ContainerImagePullPolicyEnum = field(
        default_factory=lambda: envs.GPUSTACK_RUNTIME_DEPLOY_IMAGE_PULL_POLICY,
    )
    """
    Image pull policy of the container.
    """
    profile: ContainerProfileEnum = ContainerProfileEnum.RUN
    """
    Profile of the container.
    """
    restart_policy: ContainerRestartPolicyEnum | None = None
    """
    Restart policy for the container, select from: "Always", "OnFailure", "Never".
    1. Default to "Never" for init containers.
    2. Default to "Always" for run containers.
    """
    execution: ContainerExecution | None = None
    """
    Execution specification of the container.
    """
    envs: list[ContainerEnv] | None = None
    """
    Environment variables of the container.
    """
    resources: ContainerResources | None = field(
        default=None,
        metadata={"dataclasses_json": {"encoder": lambda v: dict(v) if v else None}},
    )
    """
    Resources specification of the container.
    """
    files: list[ContainerFile] | None = None
    """
    Files of the container.
    """
    mounts: list[ContainerMount] | None = None
    """
    Mounts of the container.
    """
    ports: list[ContainerPort] | None = None
    """
    Ports of the container.
    """
    checks: list[ContainerCheck] | None = None
    """
    Health checks of the container.
    """
    rdma: bool = False
    """
    Whether to inject RDMA devices and locked-memory capabilities when available.
    """

    ##
    ## The below are internal use only fields.
    ##

    _name_rfc1123_guard: WorkloadName | None = field(
        default=None,
        init=False,
        repr=False,
        metadata={"dataclasses_json": {"exclude": lambda _: True}},
    )
    """
    Name for the workload,
    but has been guard by rfc1123 validation for certain deployment environments,
    internal use only.
    """

    @property
    def name_rfc1123_guard(self) -> WorkloadName:
        if not self._name_rfc1123_guard:
            self._name_rfc1123_guard = (
                f"gpustack-{fnv1a_64_hex(self.name)}"
                if not is_rfc1123_domain_name(self.name)
                else self.name
            )
        return self._name_rfc1123_guard


@dataclass
class WorkloadSecuritySysctl:
    """
    Sysctl settings for a workload.

    Attributes:
        name (str):
            Name of the sysctl setting.
        value (str):
            Value of the sysctl setting.

    """

    name: str
    """
    Name of the sysctl setting.
    """
    value: str
    """
    Value of the sysctl setting.
    """


@dataclass
class WorkloadSecurity:
    """
    Security context for a workload.

    Attributes:
        run_as_user (int | None):
            User ID to run the workload as.
        run_as_group (int | None):
            Group ID to run the workload as.
        fs_group (int | None):
            The group ID to own the filesystem of the workload.
        sysctls (list[WorkloadSecuritySysctl] | None):
            Sysctls to set for the workload.

    """

    run_as_user: int | None = None
    """
    User ID to run the workload as.
    """
    run_as_group: int | None = None
    """
    Group ID to run the workload as.
    """
    fs_group: int | None = None
    """
    The group ID to own the filesystem of the workload.
    """
    sysctls: list[WorkloadSecuritySysctl] | None = None
    """
    Sysctls to set for the workload.
    """


WorkloadNamespace = str
"""
Namespace for a workload.
"""

WorkloadName = str
"""
Name for a workload.
"""

DEFAULT_TERMINATION_GRACE_PERIOD_SECONDS = 30
"""
Default duration in seconds a workload needs to terminate gracefully,
which aligns with the Kubernetes API server default.
"""


@dataclass_json
@dataclass
class WorkloadPlan(WorkloadSecurity):
    """
    Base plan class for all workloads.

    Attributes:
        name (WorkloadName):
            Name for the workload, it should be unique in the deployer.
        labels (dict[str, str] | None):
            Labels for the workload.
        annotations (dict[str, str] | None):
            Annotations for the workload, applied by deployers that support them.
        instance_type (str | None):
            Name of the operator InstanceType the workload deploys onto.
        host_network (bool):
            Indicates if the containers of the workload use the host network.
        host_ipc (bool):
            Indicates if the containers of the workload use the host IPC.
        host_pid (bool | None):
            Indicates if the containers of the workload use the host PID namespace.
            Unset derives from the workload's devices: workloads using
            Ascend A5 (Ascend 950) devices enable it, e.g. for vLLM Ascend
            CPU binding. Takes precedence over pid_shared: a resolved host
            namespace makes the shared one moot, and the deployers
            materialize only the winner.
            The containers can then see and signal the host processes,
            so disable it explicitly unless the workload needs it.
        pid_shared (bool):
            Indicates if the containers of the workload share the PID namespace.
        shm_size (int | str | None):
            Configure shared memory size for the workload.
        run_as_user (int | None):
            The user ID to run the workload as.
        run_as_group (int | None):
            The group ID to run the workload as.
        fs_group (int | None):
            The group ID to own the filesystem of the workload.
        sysctls (dict[str, str] | None):
            Sysctls to set for the workload.
        termination_grace_period_seconds (int):
            Duration in seconds the containers of the workload need to terminate gracefully.
        containers (list[Container] | None):
            Containers in the workload.
            It must contain at least one "RUN" profile container.

    """

    namespace: WorkloadNamespace | None = None
    """
    Namespace for the workload.
    """
    name: WorkloadName | None = None
    """
    Name for the workload,
    it should be unique in the deployer.
    """
    labels: dict[str, str] | None = None
    """
    Labels for the workload.
    """
    annotations: dict[str, str] | None = None
    """
    Annotations for the workload.
    Only the Kubernetes deployer applies them, onto the Pod, e.g. to
    hint the operator's device plugin which accelerators to allocate.
    """
    instance_type: str | None = None
    """
    Name of the operator InstanceType the workload deploys onto.
    When set (and Kueue admission is not disabled), the Kubernetes deployer
    stamps the queue-name label of the InstanceType's entrance LocalQueue
    onto the Pod so it is admitted by Kueue.
    """
    host_network: bool = False
    """
    Indicates if the containers of the workload use the host network.
    """
    host_ipc: bool | None = None
    """
    Indicates if the containers of the workload use the host IPC.
    """
    host_pid: bool | None = None
    """
    Indicates if the containers of the workload use the host PID namespace.
    Unset derives from the workload's devices, e.g. workloads using
    Ascend A5 (Ascend 950) devices enable it.
    """
    pid_shared: bool = False
    """
    Indicates if the containers of the workload share the PID namespace.
    A resolved host_pid (explicit, or derived from the devices) takes
    precedence over this field.
    """
    shm_size: int | str | None = None
    """
    Configure shared memory size for the workload.
    """
    containers: list[Container] | None = None
    """
    Containers in the workload.
    It must contain at least one "RUN" profile container.
    """
    termination_grace_period_seconds: int = DEFAULT_TERMINATION_GRACE_PERIOD_SECONDS
    """
    Duration in seconds the containers of the workload need to terminate gracefully.
    Containers are signaled to stop, and killed once the duration elapses.
    Zero means killing immediately.
    """

    ##
    ## The below are internal use only fields.
    ##

    _name_rfc1123_guard: WorkloadName | None = field(
        default=None,
        init=False,
        repr=False,
        metadata={"dataclasses_json": {"exclude": lambda _: True}},
    )
    """
    Name for the workload,
    but has been guard by rfc1123 validation for certain deployment environments,
    internal use only.
    """

    @property
    def name_rfc1123_guard(self) -> WorkloadName:
        if not self._name_rfc1123_guard:
            self._name_rfc1123_guard = (
                f"gpustack-{fnv1a_64_hex(self.name)}"
                if not is_rfc1123_domain_name(self.name)
                else self.name
            )
        return self._name_rfc1123_guard

    def validate_and_default(self):
        """
        Validate and set defaults for the workload plan.

        Raises:
            ValueError:
                If the workload plan is invalid.

        """
        # Validate workload name.
        if not self.name:
            msg = "Workload name is required."
            raise ValueError(msg)

        # Validate at least one RUN profile container.
        if not self.containers or not any(
            c.profile == ContainerProfileEnum.RUN for c in self.containers
        ):
            msg = 'Workload must contain at least one "RUN" profile container.'
            raise ValueError(msg)

        # Default and validate termination grace period.
        if self.termination_grace_period_seconds is None:
            self.termination_grace_period_seconds = (
                DEFAULT_TERMINATION_GRACE_PERIOD_SECONDS
            )
        elif self.termination_grace_period_seconds < 0:
            msg = "Workload termination grace period must not be negative."
            raise ValueError(msg)

        # Validate workload labels, including label names and values.
        for ln, lv in self.labels.items():
            for s in ln.split("/"):
                validate_label_name_segment(s)
            validate_label_value(lv)

        # Validate container names and images.
        container_names = []
        for ci, c in enumerate(self.containers):
            if not c.name or not c.name.strip():
                msg = f"Container at index {ci} is missing a name."
                raise ValueError(msg)
            if not c.image:
                msg = f"Container '{c.name}' is missing an image."
                raise ValueError(msg)
            container_names.append(c.name)
        if len(container_names) != len(set(container_names)):
            msg = "Container names must be unique in the same workload."
            raise ValueError(msg)

        for c in self.containers:
            # Validate container mounts.
            for m in c.mounts or []:
                m.validate()
            # Default restart policy.
            if c.profile == ContainerProfileEnum.INIT:
                if not c.restart_policy:
                    c.restart_policy = ContainerRestartPolicyEnum.NEVER
            elif not c.restart_policy:
                c.restart_policy = ContainerRestartPolicyEnum.ALWAYS
            # Mutate container command.
            if c.execution and c.execution.command_script:
                if c.execution.readonly_rootfs:
                    msg = f"Readonly rootfs Container '{c.name}' cannot configure `command_script`."
                    raise ValueError(msg)
                command_script_name = f"/gpustack-command-{fnv1a_32_hex(c.name)}"
                command_script = ContainerFile(
                    path=command_script_name,
                    mode=0o755,
                    content=c.execution.command_script,
                )
                if not c.files:
                    c.files = []
                c.files.append(command_script)
                c.execution.command = [command_script_name]  # Override command.
                c.execution.command_script = None
            # Adjust images.
            c.image = adjust_image_with_envs(c.image)
            # Correct runner image if needed.
            if envs.GPUSTACK_RUNTIME_DEPLOY_CORRECT_RUNNER_IMAGE:
                c.image, ok = correct_runner_image(c.image)
                if not ok and ":Host" in c.image:
                    msg = (
                        f"Runner image correction failed for Container image {c.image}"
                    )
                    raise ValueError(msg)

    def to_json(self) -> str:
        """
        Convert the workload plan to a JSON string.

        Returns:
            The JSON string.

        """
        return safe_json(self, indent=2)

    def to_yaml(self) -> str:
        """
        Convert the workload plan to a YAML string.

        Returns:
            The YAML string.

        """
        return safe_yaml(self, indent=2, sort_keys=False)


def _resolve_host_pid(
    workload: WorkloadPlan,
    uses_ascend_a5: bool,
) -> bool:
    """
    Resolve whether the containers of the workload join the host PID namespace.

    An unset host_pid derives from the workload's devices: workloads using
    Ascend A5 (Ascend 950) devices enable it, e.g. for vLLM Ascend CPU
    binding. A resolved host PID namespace takes precedence over pid_shared:
    a container joins either the host namespace or the workload one, never
    both, and the deployers materialize only the winner.

    """
    if workload.host_pid is None:
        return uses_ascend_a5
    return workload.host_pid


def _pid_namespace(
    workload: WorkloadPlan,
    shared_namespace: str | dict[str, str],
    uses_ascend_a5: bool,
) -> str | dict[str, str] | None:
    """
    Resolve the PID namespace the containers of the workload join.

    A workload either joins the host PID namespace, e.g. for vLLM Ascend CPU
    binding, or the namespace the containers share with each other.

    """
    if _resolve_host_pid(workload, uses_ascend_a5):
        return "host"
    if workload.pid_shared:
        return shared_namespace
    return None


class WorkloadStatusStateEnum(str, Enum):
    """
    Enum for workload status states.

    Transitions:
    ```
                                    > - - - - - - - -
                                   |                |
    UNKNOWN - -> PENDING - -> INITIALIZING          - - - - - > FAILED | UNHEALTHY | INACTIVE
                   |               |                |                        |
                   |               - - - - - - > RUNNING <- - - - - - - - - -
                   |                               |
                   - - - - - - - - - - - - - - - >
    ```
    """

    UNKNOWN = "Unknown"
    """
    The workload state is unknown.
    """
    PENDING = "Pending"
    """
    The workload is pending.
    """
    INITIALIZING = "Initializing"
    """
    The workload is initializing.
    """
    RUNNING = "Running"
    """
    The workload is running.
    """
    UNHEALTHY = "Unhealthy"
    """
    The workload is unhealthy.
    """
    FAILED = "Failed"
    """
    The workload has failed.
    """
    INACTIVE = "Inactive"
    """
    The workload is inactive.
    """

    def __str__(self):
        return self.value


WorkloadOperationToken = str
"""
Token for a workload operation.
"""


@dataclass_json
@dataclass
class WorkloadStatusOperation:
    """
    An operation for a workload.
    """

    name: str
    """
    Name representing the operating target, e.g., human-readable container name.
    """
    token: WorkloadOperationToken
    """
    Token of the operation, e.g, container ID.
    """

    ##
    ## The below are internal use only fields.
    ##

    _name_rfc1123_guard: WorkloadName | None = field(
        default=None,
        init=False,
        repr=False,
        metadata={"dataclasses_json": {"exclude": lambda _: True}},
    )
    """
    Name for the workload,
    but has been guard by rfc1123 validation for certain deployment environments,
    internal use only.
    """

    @property
    def name_rfc1123_guard(self) -> WorkloadName:
        if not self._name_rfc1123_guard:
            self._name_rfc1123_guard = (
                f"gpustack-{fnv1a_64_hex(self.name)}"
                if not is_rfc1123_domain_name(self.name)
                else self.name
            )
        return self._name_rfc1123_guard


@dataclass_json
@dataclass
class WorkloadStatusExit:
    """
    An exit information of a workload's container.

    Attributes:
        name (str):
            Name representing the exited target, e.g., human-readable container name.
        token (WorkloadOperationToken):
            Token of the exited target, e.g., container ID.
        exit_code (int | None):
            Exit code of the container.
        reason (str):
            Short reason of the termination or the blocking.
        message (str):
            Detailed message of the termination or the blocking.
        started_at (str):
            Start time of the container's last execution.
        finished_at (str):
            Finish time of the container's last execution.
        restart_count (int):
            Restart times of the container.

    """

    name: str
    """
    Name representing the exited target, e.g., human-readable container name.
    """
    token: WorkloadOperationToken
    """
    Token of the exited target, e.g. container ID,
    which addresses the same container as the logs/exec operations.
    """
    exit_code: int | None = None
    """
    Exit code of the container,
    None if the container has not terminated, e.g. blocked from starting.
    """
    reason: str = ""
    """
    Short reason of the termination or the blocking,
    e.g. "OOMKilled", "Error", "ImagePullBackOff".
    """
    message: str = ""
    """
    Detailed message of the termination or the blocking.
    """
    started_at: str = ""
    """
    Start time of the container's last execution,
    empty if the container has never started.
    """
    finished_at: str = ""
    """
    Finish time of the container's last execution,
    empty if the container has not finished.
    """
    restart_count: int = 0
    """
    Restart times of the container.
    """


_CONTAINER_EXITED_STATUSES = ("exited", "dead", "restarting")
"""
Container statuses carrying an exit code. "restarting" is one of them: a
crash-looping container sits there between attempts with the last attempt's
ExitCode already filled in, and that code is the diagnosis being asked for.
"""

_CONTAINER_UNSET_TIMESTAMP_PREFIX = "0001-01-01"
"""
What Docker fills an unset timestamp with -- Go's zero time -- rather than
omitting the key, which is why a plain `.get(..., "")` never defaults.
"""


def parse_container_exit(
    c: Any,
    component_name_label: str,
) -> WorkloadStatusExit | None:
    """
    Build the exit entry of a container that has terminated.

    Docker and Podman report the same State object -- podman-py is Docker-API
    compatible and both call sites inspect a fully reloaded container -- so both
    deployers share this. Keeping it in one place is the point: the reason
    derivation and the timestamp normalization below are exactly the kind of
    detail that silently drifts when it lives in two files.

    Args:
        c:
            A Docker-API-compatible container to inspect.
        component_name_label:
            The label the deployer names its components with.

    Returns:
        A WorkloadStatusExit if the container has terminated, None if it is
        still running or pending and so contributes nothing.

    """
    if c.status not in _CONTAINER_EXITED_STATUSES:
        return None

    # Every read is .get()-able: a container whose State is missing keys (or
    # missing entirely) must degrade gracefully, never raise.
    state = c.attrs.get("State", {}) or {}

    exit_code = state.get("ExitCode")
    if state.get("OOMKilled"):
        reason = "OOMKilled"
    elif state.get("Error"):
        reason = "Error"
    elif exit_code not in (0, None):
        # Docker fills State.Error for a container that failed to *start*, not
        # for one that ran and exited non-zero -- the commonest crash of all.
        # Without this the caller has an exit code and no reason, so it sets no
        # state_message, while the Kubernetes deployer reports "Error" for the
        # same event. Same field, same answer, either backend.
        reason = "Error"
    else:
        reason = ""

    return WorkloadStatusExit(
        name=c.labels.get(component_name_label, "") or c.name,
        token=c.attrs.get("Id", "") or c.name,
        exit_code=exit_code,
        reason=reason,
        message=state.get("Error", ""),
        started_at=_parse_container_timestamp(state.get("StartedAt")),
        finished_at=_parse_container_timestamp(state.get("FinishedAt")),
        restart_count=c.attrs.get("RestartCount", 0),
    )


def _parse_container_timestamp(value: str | None) -> str:
    """
    Normalize a container's State timestamp to what WorkloadStatusExit promises.

    Args:
        value:
            The raw timestamp as the container's State reports it.

    Returns:
        The timestamp, empty if it never happened.

    """
    if not value or value.startswith(_CONTAINER_UNSET_TIMESTAMP_PREFIX):
        # WorkloadStatusExit documents these as empty when they never happened,
        # and Go's zero time rendered by a UI reads as "January 1, year 1".
        return ""
    # Docker reports 9-digit nanoseconds where the Kubernetes deployer formats 6
    # (_TIMESTAMP_FORMAT), and strptime's %f accepts at most 6, so a consumer
    # parsing this field would succeed on one backend and raise on the other.
    return re.sub(r"(\.\d{6})\d+", r"\1", value)


@dataclass_json
@dataclass
class WorkloadStatus:
    """
    Base status class for all workloads.

    Attributes:
        name (WorkloadName):
            Name for the workload, it should be unique in the deployer.
        created_at str:
            Creation time of the workload.
        namespace (WorkloadNamespace | None):
            Namespace for the workload.
        labels (dict[str, str] | None):
            Labels for the workload.
        annotations (dict[str, str] | None):
            Annotations for the workload.
        state_message (str):
            Message accompanying the current state.
        executable (list[WorkloadStatusOperation]):
            The operation for the executable containers of the workload.
        loggable (list[WorkloadStatusOperation]):
            The operation for the loggable containers of the workload.
        exits (list[WorkloadStatusExit]):
            The exit information for the terminated or start-blocked containers
            of the workload.
        state (WorkloadStatusStateEnum):
            Current state of the workload.

    """

    name: WorkloadName
    """
    Name for the workload,
    it should be unique in the deployer.
    """
    created_at: str
    """
    Creation time of the workload.
    """
    namespace: WorkloadNamespace | None = None
    """
    Namespace for the workload.
    """
    labels: dict[str, str] | None = field(default_factory=dict)
    """
    Labels for the workload.
    """
    annotations: dict[str, str] | None = field(default_factory=dict)
    """
    Annotations for the workload.
    """
    state_message: str = ""
    """
    Message accompanying the current state, e.g. the Kubernetes Pod's
    status message on failure (such as a device-plugin admission rejection).
    """
    executable: list[WorkloadStatusOperation] | None = field(default_factory=list)
    """
    The operation for the executable containers of the workload.
    """
    loggable: list[WorkloadStatusOperation] | None = field(default_factory=list)
    """
    The operation for the loggable containers of the workload.
    """
    exits: list[WorkloadStatusExit] | None = field(default_factory=list)
    """
    The exit information for the terminated or start-blocked containers
    of the workload, one entry per container.
    Containers in neither state are not listed.
    """
    state: WorkloadStatusStateEnum = WorkloadStatusStateEnum.UNKNOWN
    """
    The current state of the workload.
    """


class WorkloadExecStream(ABC):
    """
    Base class for exec stream.
    """

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    @property
    def closed(self) -> bool:
        return False

    @abstractmethod
    def fileno(self) -> int:
        raise NotImplementedError

    @abstractmethod
    def read(self, size: int = -1) -> bytes | None:
        raise NotImplementedError

    @abstractmethod
    def write(self, data: bytes) -> int:
        raise NotImplementedError

    @abstractmethod
    def close(self):
        raise NotImplementedError


def _default_args(func):
    """
    Decorator to set default args for deployer methods.

    """

    def wrapper(self, *args, async_mode=None, **kwargs):
        if async_mode is None:
            async_mode = envs.GPUSTACK_RUNTIME_DEPLOY_ASYNC
        return func(
            self,
            *args,
            async_mode=async_mode,
            **kwargs,
        )

    return wrapper


@dataclass
class DevicesMaterial:
    manufacturer: ManufacturerEnum = ManufacturerEnum.UNKNOWN
    """
    Manufacturer of devices,
    e.g. for NVIDIA, it is ManufacturerEnum.NVIDIA.
    """
    runtime_env: str = ""
    """
    Runtime visible devices env name for devices,
    e.g. for NVIDIA, it is CUDA_VISIBLE_DEVICES.
    """
    backend_env: list[str] = field(default_factory=list)
    """
    Backend visible devices env name for devices,
    e.g. for AMD, it can be both HIP_VISIBLE_DEVICES and ROCR_VISIBLE_DEVICES.
    """
    cdi: str = ""
    """
    CDI key for devices,
    e.g. for NVIDIA, it is nvidia.com/gpu.
    """
    runtime_values: dict[str, str] = field(default_factory=dict)
    """
    Mapping devices to runtime visible devices env values,
    the key is the device index string,
    the value is the device index string, physical id string, or uuid.
    For example, {"0": "GPU-11111111-2222-3333-4444-555555555555"} for NVIDIA.
    """
    backend_values: dict[str, dict[str, str]] = field(default_factory=dict)
    """
    Mapping devices to backend visible devices env values,
    the key is the device index string,
    the value is the device index string or aligned device index string.
    For example, {"NPU_VISIBLE_DEVICES": {"4": "0", "5": "1"}} for Ascend.
    """
    numa_affinities: dict[str, str] = field(default_factory=dict)
    """
    Mapping devices to NUMA affinities,
    the key is the device index string,
    the value is the NUMA node string.
    For example, {"0": "0-1"}.
    """
    cpus_affinities: dict[str, str] = field(default_factory=dict)
    """
    Mapping devices to CPUs affinities,
    the key is the device index string,
    the value is the CPU cores string.
    For example, {"0": "0-7"}.
    """
    arch_families: dict[str, str] = field(default_factory=dict)
    """
    Mapping devices to architecture family names,
    the key is the device index string,
    the value is the architecture family string (e.g., "Ascend950PR").
    """
    hccl_topo_file_path: str | None = None
    """
    Default Ascend A5 HCCL topology file path resolved from DCMI V2 product queries.
    """
    runtime_value_aliases: dict[str, str] = field(default_factory=dict)
    """
    Optional lookup aliases (such as device UUIDs) that resolve to runtime
    visible devices values without inflating `runtime_values` counts or
    duplicating entries in `get_runtime_visible_devices()`.
    """
    cdi_companion_values: dict[str, str] = field(default_factory=dict)
    """
    Optional mapping from CDI device tokens (index, UUID, or card name) to
    canonical vendor companion environment values (e.g. Biren `card_<node_id>`).
    """


UNKNOWN_RUNTIME_ENV = "UNKNOWN_RUNTIME_VISIBLE_DEVICES"


class Deployer(ABC):
    """
    Base class for all deployers.
    """

    _name: str = "unknown"
    """
    Name of the deployer.
    """
    _pool: ThreadPoolExecutor | None = None
    """
    Thread pool for the deployer.
    """
    _materials: dict[str, DevicesMaterial] | None = None
    """
    Mapping devices materials,
    the key is the runtime visible devices env name,
    the value is the corresponding devices material.
    For example:
    {
        "NVIDIA_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.NVIDIA,
            runtime_env="NVIDIA_VISIBLE_DEVICES",
            backend_env=["CUDA_VISIBLE_DEVICES"],
            cdi="nvidia.com/gpu",
            runtime_values={"0": "GPU-11111111-2222-3333-4444-555555555555"},
            backend_values={"CUDA_VISIBLE_DEVICES": {"0": "0"}},
            numa_affinities={"0": "0-1"},
            cpus_affinities={"0": "0-7"},
        ),
        "AMD_VISIBLE_DEVICES": DevicesMaterial(
            manufacturer=ManufacturerEnum.AMD,
            runtime_env="AMD_VISIBLE_DEVICES",
            backend_env=["HIP_VISIBLE_DEVICES", "ROCR_VISIBLE_DEVICES"],
            cdi="amd.com/gpu",
            runtime_values={"0": "0", "1": "1"},
            backend_values={"HIP_VISIBLE_DEVICES": {"0": "0", "1": "1"},"ROCR_VISIBLE_DEVICES": {"0": "0", "1": "1"}},
            numa_affinities={"0": "0-1", "1": "0-1"},
            cpus_affinities={"0": "0-7", "1": "8-15"},
        ),
    }.
    """

    @staticmethod
    @abstractmethod
    def is_supported() -> bool:
        """
        Check if the deployer is supported in the current environment.

        Returns:
            True if supported, False otherwise.

        """
        raise NotImplementedError

    def __init__(self, name: str):
        self._name = name
        self._materials_lock = Lock()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def _prepare(self) -> dict[str, DevicesMaterial]:
        """
        Build and cache device materials while the caller holds the cache lock.
        """
        materials = self._detect_materials()
        if materials:
            self._materials = materials
            return materials

        # Keep the generic fallback available without caching an empty detection.
        ben = "UNKNOWN_BACKEND_VISIBLE_DEVICES"
        return {
            UNKNOWN_RUNTIME_ENV: DevicesMaterial(
                manufacturer=ManufacturerEnum.UNKNOWN,
                runtime_env=UNKNOWN_RUNTIME_ENV,
                backend_env=[ben],
                cdi="unknown.com/gpu",
                runtime_values={"all": "all"},
                backend_values={ben: {"all": "all"}},
            ),
        }

    def _detect_materials(self) -> dict[str, DevicesMaterial]:
        materials: dict[str, DevicesMaterial] = {}
        devices = detect_devices(fast=False)
        if self.allowed_mig_devices:
            devices = expand_mig_devices(devices)

        group_devices = group_devices_by_manufacturer(devices)

        if group_devices:
            for manu, devs in group_devices.items():
                backend = manufacturer_to_backend(manu)
                resource_key = (
                    envs.GPUSTACK_RUNTIME_DETECT_BACKEND_MAP_RESOURCE_KEY.get(backend)
                )
                if resource_key is None:
                    continue
                ren = envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES.get(
                    resource_key,
                )
                ben_list = envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_BACKEND_VISIBLE_DEVICES.get(
                    resource_key,
                )
                cdi = envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_CDI.get(
                    resource_key,
                )
                if ren and ben_list:
                    valued_runtime_uuid = (
                        self.allowed_runtime_uuid_values
                        and (
                            ren
                            in envs.GPUSTACK_RUNTIME_DEPLOY_RUNTIME_VISIBLE_DEVICES_VALUE_UUID
                        )
                        and manu != ManufacturerEnum.ASCEND
                    )
                    dev_runtime_values: dict[str, str] = {}
                    dev_runtime_value_aliases: dict[str, str] = {}
                    dev_cdi_companion_values: dict[str, str] = {}
                    dev_backend_values: dict[str, str] = {}
                    dev_backend_aligned_values: dict[str, str] = {}
                    dev_numa_affinities: dict[str, str] = {}
                    dev_cpus_affinities: dict[str, str] = {}
                    dev_arch_families: dict[str, str] = {}
                    dev_hccl_topo_file_path: str | None = None
                    for dev_i, dev in enumerate(devs):
                        dev_index = str(dev.index)
                        dev_appendix = dev.appendix or {}
                        dev_arch_family = dev_appendix.get("arch_family")
                        if valued_runtime_uuid:
                            dev_runtime_values[dev_index] = dev.uuid
                        elif manu == ManufacturerEnum.ASCEND:
                            if is_a5_arch_family(dev_arch_family):
                                # On Ascend A5, ascend-docker-runtime and CDI
                                # address /dev/davinci<N> by DCMI logic id.
                                logic_id = dev_appendix.get("logic_id")
                                dev_runtime_values[dev_index] = (
                                    str(logic_id) if logic_id is not None else dev_index
                                )
                                if not dev_hccl_topo_file_path:
                                    topo_path = dev_appendix.get("hccl_topo_file_path")
                                    if isinstance(topo_path, str) and topo_path:
                                        dev_hccl_topo_file_path = topo_path
                            else:
                                # On earlier Ascend generations,
                                # ascend-docker-runtime and CDI address each NPU
                                # by the driver's physical id.
                                physical_id = dev_appendix.get("physical_id")
                                dev_runtime_values[dev_index] = (
                                    str(physical_id)
                                    if physical_id is not None
                                    else dev_index
                                )
                        elif manu == ManufacturerEnum.BIREN:
                            node_id = dev_appendix.get("node_id")
                            card_name = (
                                f"card_{node_id}"
                                if node_id is not None
                                else f"card_{dev_index}"
                            )
                            dev_runtime_values[dev_index] = card_name
                        elif manu == ManufacturerEnum.ENFLAME:
                            minor_number = dev_appendix.get("minor_number")
                            dev_runtime_values[dev_index] = (
                                str(minor_number)
                                if minor_number is not None
                                else dev_index
                            )
                        else:
                            dev_runtime_values[dev_index] = dev_index
                        dev_backend_values[dev_index] = dev_index
                        if dev_appendix.get("sliced", False):
                            dev_backend_values[dev_index] = dev.uuid
                        dev_backend_aligned_values[dev_index] = str(dev_i)
                        dev_numa_affinities[dev_index] = dev_appendix.get("numa", "")
                        dev_cpus_affinities[dev_index] = map_numa_node_to_cpu_affinity(
                            dev_numa_affinities[dev_index],
                        )
                        if manu == ManufacturerEnum.INTEL and dev.uuid:
                            # Level Zero parses ZE_AFFINITY_MASK as device
                            # ordinals only (never UUIDs), so translate UUID
                            # requests back to their ordinal and affinities.
                            dev_backend_values[dev.uuid] = dev_index
                            dev_backend_aligned_values[dev.uuid] = str(dev_i)
                            dev_numa_affinities[dev.uuid] = dev_numa_affinities[
                                dev_index
                            ]
                            dev_cpus_affinities[dev.uuid] = dev_cpus_affinities[
                                dev_index
                            ]
                        elif manu == ManufacturerEnum.BIREN:
                            node_id = dev_appendix.get("node_id")
                            card_name = (
                                f"card_{node_id}"
                                if node_id is not None
                                else f"card_{dev_index}"
                            )
                            # Always preserve card_<node_id> for companion
                            # BR_PHY_CARDS even when VALUE_UUID is configured.
                            dev_cdi_companion_values[dev_index] = card_name
                            dev_cdi_companion_values[card_name] = card_name
                            dev_cdi_companion_values[dev_runtime_values[dev_index]] = (
                                card_name
                            )
                            if dev.uuid:
                                # Keep runtime_values strictly one entry per device so
                                # counts and "all" expansion do not duplicate, while
                                # UUID requests still map to card_<node_id>, backend
                                # ordinals, and affinities.
                                dev_runtime_value_aliases[dev.uuid] = (
                                    dev_runtime_values[dev_index]
                                )
                                dev_cdi_companion_values[dev.uuid] = card_name
                                dev_backend_values[dev.uuid] = dev_index
                                dev_backend_aligned_values[dev.uuid] = str(dev_i)
                                dev_numa_affinities[dev.uuid] = dev_numa_affinities[
                                    dev_index
                                ]
                                dev_cpus_affinities[dev.uuid] = dev_cpus_affinities[
                                    dev_index
                                ]
                        elif manu == ManufacturerEnum.KUNLUNXIN and dev.uuid:
                            # Map UUID aliases to the same runtime value as their
                            # index so mixed index/UUID requests deduplicate to one
                            # card when deriving compact XPU_VISIBLE_DEVICES.
                            dev_runtime_value_aliases[dev.uuid] = dev_runtime_values[
                                dev_index
                            ]
                            dev_backend_values[dev.uuid] = dev_index
                            dev_backend_aligned_values[dev.uuid] = str(dev_i)
                            dev_numa_affinities[dev.uuid] = dev_numa_affinities[
                                dev_index
                            ]
                            dev_cpus_affinities[dev.uuid] = dev_cpus_affinities[
                                dev_index
                            ]
                        dev_arch_families[dev_index] = (
                            str(dev_arch_family) if dev_arch_family else ""
                        )

                    materials[ren] = DevicesMaterial(
                        manufacturer=manu,
                        runtime_env=ren,
                        backend_env=ben_list,
                        cdi=cdi,
                        runtime_values=dev_runtime_values,
                        backend_values={
                            ben: (
                                dev_backend_aligned_values
                                if (
                                    ben
                                    in envs.GPUSTACK_RUNTIME_DEPLOY_BACKEND_VISIBLE_DEVICES_VALUE_ALIGNMENT
                                )
                                else dev_backend_values
                            )
                            for ben in ben_list
                        },
                        numa_affinities=dev_numa_affinities,
                        cpus_affinities=dev_cpus_affinities,
                        arch_families=dev_arch_families,
                        hccl_topo_file_path=dev_hccl_topo_file_path,
                        runtime_value_aliases=dev_runtime_value_aliases,
                        cdi_companion_values=dev_cdi_companion_values,
                    )

        return materials

    def _get_materials(
        self,
    ) -> dict[str, DevicesMaterial]:
        """
        Return the devices materials mapping.

        Returns:
            A dictionary mapping runtime visible devices environment variable names
            to corresponding devices materials.

        """
        if self._materials is not None:
            return self._materials
        with self._materials_lock:
            if self._materials is not None:
                return self._materials
            return self._prepare()

    def get_manufacturer(
        self,
        runtime_env: str,
    ) -> ManufacturerEnum:
        """
        Return the manufacturer for the given runtime visible devices env name.

        Args:
            runtime_env:
                The runtime visible devices environment variable name.

        Returns:
            The manufacturer enum.

        """
        m = self._get_materials()

        if runtime_env not in m:
            return ManufacturerEnum.UNKNOWN

        return m[runtime_env].manufacturer

    def get_device_arch_families(
        self,
        runtime_env: str,
        resource_values: list[str] | None = None,
        *,
        all_devices: bool = False,
    ) -> list[str]:
        """
        Return the architecture family names for requested devices of a runtime env.

        Args:
            runtime_env:
                The runtime visible devices environment variable name.
            resource_values:
                The requested device index strings.
            all_devices:
                When True, return architecture families for all detected devices
                under runtime_env.

        Returns:
            A list of non-empty architecture family names.

        """
        m = self._get_materials()
        if runtime_env not in m:
            return []

        rm = m[runtime_env]
        if all_devices or not resource_values or resource_values == ["all"]:
            return [f for f in rm.arch_families.values() if f]

        return [
            family for v in resource_values if (family := rm.arch_families.get(v, ""))
        ]

    def get_hccl_topo_file_path(
        self,
        runtime_env: str,
    ) -> str | None:
        """
        Return the default Ascend A5 HCCL topology file path for a runtime env.

        Args:
            runtime_env:
                The runtime visible devices environment variable name.

        Returns:
            The default HCCL topology file path if available, otherwise None.

        """
        m = self._get_materials()
        if runtime_env not in m:
            return None

        return m[runtime_env].hccl_topo_file_path or None

    def resolve_cdi_companion_values(
        self,
        runtime_env: str,
        cdi_devices: list[str],
    ) -> list[str]:
        """
        Resolve canonical companion environment values (such as Biren
        ``card_<node_id>``) from CDI device strings in request order.

        Args:
            runtime_env:
                The runtime visible devices environment variable name.
            cdi_devices:
                Resolved CDI device identifiers (e.g. ``birentech.com/gpu=card_0``
                or ``birentech.com/gpu=<uuid>``).

        Returns:
            Deduplicated canonical companion values preserving request order.

        """
        rm = self._get_materials().get(runtime_env)
        companion_map = rm.cdi_companion_values if rm else {}
        return list(
            dict.fromkeys(
                companion_map.get(token, token)
                for item in cdi_devices
                if (token := item.split("=", 1)[-1])
            ),
        )

    def format_env_visible_devices(
        self,
        runtime_env: str,
        values: list[str],
        *,
        all_or_privileged: bool = False,
    ) -> str:
        """
        Format the Env-mode visible devices value for a runtime environment.

        For Kunlunxin (which has no OCI container runtime and reads
        ``XPU_VISIBLE_DEVICES`` as 0-based ordinals), an all-device or
        privileged Env request aligns sparse physical indices to compact
        ``0,1,...,N-1`` ordinals when alignment is enabled.

        Args:
            runtime_env:
                The runtime visible devices environment variable name.
            values:
                The resolved visible device tokens.
            all_or_privileged:
                Whether all host devices are exposed to the container.

        Returns:
            Comma-separated visible devices string.

        """
        if (
            all_or_privileged
            and self.get_manufacturer(runtime_env) == ManufacturerEnum.KUNLUNXIN
            and runtime_env
            in envs.GPUSTACK_RUNTIME_DEPLOY_BACKEND_VISIBLE_DEVICES_VALUE_ALIGNMENT
        ):
            count = len(dict.fromkeys(values))
            return ",".join(str(i) for i in range(count))
        return ",".join(values)

    def get_runtime_envs(
        self,
    ) -> list[str]:
        """
        Return the supported runtime visible devices env names.

        Returns:
            A list of supported runtime visible devices environment variable names.

        """
        m = self._get_materials()
        return list(m.keys())

    def get_runtime_visible_devices(
        self,
        runtime_env: str,
        fmt: str = "plain",
    ) -> list[str] | dict[str, str]:
        """
        Return the runtime visible devices values for the given runtime visible devices env name.

        Args:
            runtime_env:
                The runtime visible devices environment variable name.
            fmt:
                The format of the returned values,
                can be "cdi", "plain" or "kdp".

        Returns:
            A list of runtime visible devices values if fmt is "cdi" or "plain",
            or a dictionary mapping CDI resource to the count of runtime visible devices if fmt is "kdp".

        """
        m = self._get_materials()

        if runtime_env not in m:
            return []

        rm = m[runtime_env]
        if fmt in ("cdi", "kdp") and not rm.cdi:
            msg = f"No CDI kind configured for {runtime_env}"
            raise OperationError(msg)

        if fmt == "cdi":
            return [f"{rm.cdi}={v}" for v in rm.runtime_values.values()]
        if fmt == "plain":
            return list(rm.runtime_values.values())

        return {
            cdi_kind_to_kdp_resource(rm.cdi): str(len(rm.runtime_values)),
        }

    def map_runtime_visible_devices(
        self,
        runtime_env: str,
        resource_values: list[str],
        fmt: str = "plain",
    ) -> list[str] | dict[str, str]:
        """
        Map the given resource values to runtime visible devices values
        for the given runtime visible devices env name.

        Args:
            runtime_env:
                The runtime visible devices environment variable name.
            resource_values:
                The resource values to map.
            fmt:
                The format of the returned values,
                can be "cdi", "plain" or "kdp".

        Returns:
            A list of mapped runtime visible devices values if fmt is "cdi" or "plain",
            or a dictionary mapping CDI resource to the count of runtime visible devices if fmt is "kdp".

        """
        m = self._get_materials()

        if runtime_env not in m:
            return []

        rm = m[runtime_env]
        if fmt in ("cdi", "kdp") and not rm.cdi:
            msg = f"No CDI kind configured for {runtime_env}"
            raise OperationError(msg)
        if fmt == "cdi":
            return [
                f"{rm.cdi}={rm.runtime_values.get(v, rm.runtime_value_aliases.get(v, v))}"
                for v in resource_values
            ]
        if fmt == "plain":
            return [
                rm.runtime_values.get(v, rm.runtime_value_aliases.get(v, v))
                for v in resource_values
            ]
        return {
            cdi_kind_to_kdp_resource(rm.cdi): str(len(resource_values)),
        }

    def map_backend_visible_devices(
        self,
        runtime_envs: list[str],
        resource_values: list[str],
    ) -> dict[str, str]:
        """
        Map the given resource values to backend visible devices values
        for the given runtime visible devices env names.

        Args:
            runtime_envs:
                The runtime visible devices environment variable names.
            resource_values:
                The resource values to map.

        Returns:
            A dictionary mapping backend visible devices environment variable names
            to corresponding mapped backend visible devices values.

        """
        m = self._get_materials()

        ret = {}
        for runtime_env in runtime_envs:
            if runtime_env not in m:
                continue
            rm = m[runtime_env]
            for ben in rm.backend_env:
                mapped: list[str] = []
                for v in resource_values:
                    if v in rm.backend_values[ben]:
                        mapped.append(rm.backend_values[ben][v])
                    elif rm.manufacturer == ManufacturerEnum.INTEL:
                        msg = (
                            f"Unknown Intel device {v!r} for {ben}: "
                            "not found in detected devices"
                        )
                        raise OperationError(msg)
                    else:
                        mapped.append(v)
                ret[ben] = ",".join(mapped)
        return ret

    def count_requested_devices(
        self,
        runtime_envs: list[str],
        resource_values: list[str],
    ) -> int:
        """
        Count the devices a resource request resolves to.

        "all" is a stand-in for every device the host has, so it is measured
        rather than counted as the single literal token it is written as.

        Args:
            runtime_envs:
                The runtime visible devices environment variable names.
            resource_values:
                The resource values requested, as split from the resource
                value, e.g. ``["0", "1"]`` or ``["all"]``.

        Returns:
            The number of devices the request resolves to.

        """
        if resource_values == ["all"]:
            return sum(
                len(self.get_runtime_visible_devices(runtime_env, "plain"))
                for runtime_env in runtime_envs
            )
        return len(resource_values)

    def map_visible_devices_ordering(
        self,
        runtime_envs: list[str],
    ) -> dict[str, str]:
        """
        Return the device ordering environment variables
        for the given runtime visible devices env names.

        Only meaningful for a container seeing more than one device:
        it must number the devices as the detector, the driver and the vendor
        tooling do, otherwise an index computed from detection addresses
        another device inside the container.
        For example, CUDA's default ordering, CUDA_DEVICE_ORDER=FASTEST_FIRST,
        sorts the visible devices by a performance heuristic, which reshuffles
        the ordinals on a heterogeneous host,
        while PCI_BUS_ID sorts by PCI bus id, as NVML and the detector enumerate,
        see https://github.com/gpustack/gpustack/issues/6041.
        Similarly, Level Zero requires ZE_ENABLE_PCI_ID_DEVICE_ORDER=1 so that
        its device ordinals follow PCI BDF order, matching the Intel detector
        and ZE_AFFINITY_MASK indices.

        Args:
            runtime_envs:
                The runtime visible devices environment variable names.

        Returns:
            A dictionary mapping device ordering environment variable names
            to corresponding values.

        """
        ordering: dict[str, str] = {}
        manufacturers = {
            self.get_manufacturer(runtime_env) for runtime_env in runtime_envs
        }
        if ManufacturerEnum.NVIDIA in manufacturers:
            ordering["CUDA_DEVICE_ORDER"] = "PCI_BUS_ID"
        if ManufacturerEnum.INTEL in manufacturers:
            ordering["ZE_ENABLE_PCI_ID_DEVICE_ORDER"] = "1"
        return ordering

    def map_visible_devices_affinities(
        self,
        runtime_envs: list[str],
        resource_values: list[str],
    ) -> dict[str, str]:
        """
        Map the given resource values to visible devices affinities
        for the given runtime visible devices env names.

        Args:
            runtime_envs:
                The runtime visible devices environment variable names.
            resource_values:
                The resource values to map.

        Returns:
            A dictionary mapping "cpuset_cpus" and/or "cpuset_mems"
            to corresponding mapped affinities strings.

        """
        valued_affinity = (
            envs.GPUSTACK_RUNTIME_DEPLOY_CPU_AFFINITY
            or envs.GPUSTACK_RUNTIME_DEPLOY_NUMA_AFFINITY
        )
        if not valued_affinity:
            return {}

        m = self._get_materials()

        ret = {}
        for runtime_env in runtime_envs:
            if runtime_env not in m:
                continue
            rm = m[runtime_env]
            cpus_set = set[str]()
            numas_set = set[str]()
            for v in resource_values:
                if v in rm.cpus_affinities:
                    cpus_set.add(rm.cpus_affinities[v])
                if not envs.GPUSTACK_RUNTIME_DEPLOY_NUMA_AFFINITY:
                    continue
                if v in rm.numa_affinities:
                    numas_set.add(rm.numa_affinities[v])
            if cpus := ",".join(sorted(cpus_set)):
                ret["cpuset_cpus"] = cpus
            if numas := ",".join(sorted(numas_set)):
                ret["cpuset_mems"] = numas
        return ret

    @property
    def name(self) -> str:
        """
        Return the name of the deployer.

        Returns:
            The name of the deployer.

        """
        return self._name

    @property
    def allowed_runtime_uuid_values(self) -> bool:
        """
        Return whether the deployer allows using UUIDs as runtime visible devices values.

        Returns:
            True if allowed, False otherwise.

        """
        return True

    @property
    def allowed_backend_uuid_values(self) -> bool:
        """
        Return whether the deployer allows using UUIDs as backend visible devices values.

        Returns:
            True if allowed, False otherwise.

        """
        return True

    @property
    def allowed_mig_devices(self) -> bool:
        """
        Return whether the deployer addresses the MIG devices of a MIG-partitioned
        card, instead of the card itself.

        Returns:
            True if addressed, False otherwise.

        """
        return True

    def close(self):
        if self._pool:
            self._pool.shutdown(cancel_futures=True)
            self._pool = None
            if hasattr(atexit, "unregister"):
                atexit.unregister(self.close)

    @property
    def pool(self):
        """
        Create thread pool on first request
        avoids instantiating unused threadpool for blocking clients.
        """
        if self._pool is None:
            atexit.register(self.close)
            pool_threads = envs.GPUSTACK_RUNTIME_DEPLOY_ASYNC_THREADS
            if pool_threads and pool_threads < 1:
                pool_threads = None
            self._pool = ThreadPoolExecutor(
                max_workers=pool_threads,
                thread_name_prefix=f"runtime-deployer-{self.name}",
            )
        return self._pool

    @_default_args
    def create(
        self,
        workload: WorkloadPlan,
        async_mode: bool | None = None,
    ):
        """
        Deploy the given workload.

        Args:
            workload:
                The workload to deploy.
            async_mode:
                Whether to execute in a separate thread.

        Raises:
            TypeError:
                If the workload type is invalid.
            ValueError:
                If the workload fails to validate.
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to deploy.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._create,
                    workload,
                )
                future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous workload creation failed."
                raise OperationError(msg) from e
        else:
            self._create(workload)

    @abstractmethod
    def _create(self, workload: WorkloadPlan):
        """
        Deploy the given workload.

        Args:
            workload:
                The workload to deploy.

        Raises:
            TypeError:
                If the workload type is invalid.
            ValueError:
                If the workload fails to validate.
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to deploy.

        """
        raise NotImplementedError

    @_default_args
    def get(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        async_mode: bool | None = None,
    ) -> WorkloadStatus | None:
        """
        Get the status of a workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            The status if found, None otherwise.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to get.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._get,
                    name,
                    namespace,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous workload get failed."
                raise OperationError(msg) from e
        else:
            return self._get(name, namespace)

    @abstractmethod
    def _get(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
    ) -> WorkloadStatus | None:
        """
        Get the status of a workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.

        Returns:
            The status if found, None otherwise.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to get.

        """
        raise NotImplementedError

    @_default_args
    def delete(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        *,
        grace_period_seconds: int | None = None,
        async_mode: bool | None = None,
    ) -> WorkloadStatus | None:
        """
        Delete a workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            grace_period_seconds:
                Duration in seconds the workload needs to terminate gracefully,
                which overrides the one declared by the workload plan.
            async_mode:
                Whether to execute in a separate thread.

        Return:
            The status if found, None otherwise.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            ValueError:
                If the grace period is negative.
            OperationError:
                If the workload fails to delete.

        """
        if grace_period_seconds is not None and grace_period_seconds < 0:
            msg = "Workload termination grace period must not be negative."
            raise ValueError(msg)

        if async_mode:
            try:
                future = self.pool.submit(
                    self._delete,
                    name,
                    namespace,
                    grace_period_seconds,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous workload delete failed."
                raise OperationError(msg) from e
        else:
            return self._delete(name, namespace, grace_period_seconds)

    @abstractmethod
    def _delete(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        grace_period_seconds: int | None = None,
    ) -> WorkloadStatus | None:
        """
        Delete a workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            grace_period_seconds:
                Duration in seconds the workload needs to terminate gracefully,
                which overrides the one declared by the workload plan.

        Return:
            The status if found, None otherwise.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to delete.

        """
        raise NotImplementedError

    @_default_args
    def list(
        self,
        namespace: WorkloadNamespace | None = None,
        labels: dict[str, str] | None = None,
        async_mode: bool | None = None,
    ) -> list[WorkloadStatus]:
        """
        List all workloads.

        Args:
            namespace:
                The namespace of the workloads.
            labels:
                Labels to filter the workloads.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            A list of workload statuses.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workloads fail to list.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._list,
                    namespace,
                    labels,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous workload list failed."
                raise OperationError(msg) from e
        else:
            return self._list(namespace, labels)

    @abstractmethod
    def _list(
        self,
        namespace: WorkloadNamespace | None = None,
        labels: dict[str, str] | None = None,
    ) -> list[WorkloadStatus]:
        """
        List all workloads.

        Args:
            namespace:
                The namespace of the workloads.
            labels:
                Labels to filter the workloads.

        Returns:
            A list of workload statuses.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workloads fail to list.

        """
        raise NotImplementedError

    async def async_logs(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        token: WorkloadOperationToken | None = None,
        timestamps: bool = False,
        tail: int | None = None,
        since: int | None = None,
        follow: bool = False,
        async_mode: bool | None = None,
    ) -> AsyncGenerator[bytes | str, None, None] | bytes | str:
        """
        Asynchronously get the logs of a workload.

        Args:
            name:
                The name of the workload to get logs.
            namespace:
                The namespace of the workload.
            token:
                The operation token of the workload.
                If not specified, get logs from the first executable container.
            timestamps:
                Show timestamps in the logs.
            tail:
                Number of lines to show from the end of the logs.
            since:
                Show logs since the given epoch in seconds.
            follow:
                Whether to follow the logs.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            The logs as a byte string or a generator yielding byte strings if follow is True.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to get logs.

        """

        def run_sync_gen(f: bool) -> Generator[bytes | str, None, None] | bytes | str:
            return self.logs(
                name=name,
                namespace=namespace,
                token=token,
                timestamps=timestamps,
                tail=tail,
                since=since,
                follow=f,
                async_mode=async_mode,
            )

        if not follow:
            return run_sync_gen(False)

        async def async_gen() -> AsyncGenerator[bytes | str, None, None]:
            loop = asyncio.get_event_loop()
            sync_gen = await loop.run_in_executor(self.pool, run_sync_gen, True)
            with contextlib.closing(sync_gen) as gen:
                for chunk in gen:
                    yield chunk

        return async_gen()

    @_default_args
    def logs(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        token: WorkloadOperationToken | None = None,
        timestamps: bool = False,
        tail: int | None = None,
        since: int | None = None,
        follow: bool = False,
        async_mode: bool | None = None,
    ) -> Generator[bytes | str, None, None] | bytes | str:
        """
        Get the logs of a workload.

        Args:
            name:
                The name of the workload to get logs.
            namespace:
                The namespace of the workload.
            token:
                The operation token of the workload.
                If not specified, get logs from the first executable container.
            timestamps:
                Show timestamps in the logs.
            tail:
                Number of lines to show from the end of the logs.
            since:
                Show logs since the given epoch in seconds.
            follow:
                Whether to follow the logs.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            The logs as a byte string or a generator yielding byte strings if follow is True.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to get logs.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._logs,
                    name,
                    namespace,
                    token,
                    timestamps,
                    tail,
                    since,
                    follow,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous workload logs failed."
                raise OperationError(msg) from e
        else:
            return self._logs(name, namespace, token, timestamps, tail, since, follow)

    @abstractmethod
    def _logs(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        token: WorkloadOperationToken | None = None,
        timestamps: bool = False,
        tail: int | None = None,
        since: int | None = None,
        follow: bool = False,
    ) -> Generator[bytes | str, None, None] | bytes | str:
        """
        Get the logs of a workload.

        Args:
            name:
                The name of the workload to get logs.
            namespace:
                The namespace of the workload.
            token:
                The operation token of the workload.
                If not specified, get logs from the first executable container.
            timestamps:
                Show timestamps in the logs.
            tail:
                Number of lines to show from the end of the logs.
            since:
                Show logs since the given epoch in seconds.
            follow:
                Whether to follow the logs.

        Returns:
            The logs as a byte string or a generator yielding byte strings if follow is True.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to get logs.

        """
        raise NotImplementedError

    @_default_args
    def exec(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        token: WorkloadOperationToken | None = None,
        detach: bool = True,
        command: list[str] | None = None,
        args: list[str] | None = None,
        async_mode: bool | None = None,
    ) -> WorkloadExecStream | bytes | str:
        """
        Execute a command in a workload.

        Args:
            name:
                The name of the workload to execute the command in.
            namespace:
                The namespace of the workload.
            token:
                The operation token of the workload.
                If not specified, execute in the first executable container.
            detach:
                Whether to detach from the command.
            command:
                The command to execute.
                If not specified, use /bin/sh and implicitly attach.
            args:
                The arguments to pass to the command.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            If detach is False, return a WorkloadExecStream.
            otherwise, return the output of the command as a byte string or string.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to execute the command.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._exec,
                    name,
                    namespace,
                    token,
                    detach,
                    command,
                    args,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous workload exec failed."
                raise OperationError(msg) from e
        else:
            return self._exec(name, namespace, token, detach, command, args)

    @abstractmethod
    def _exec(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        token: WorkloadOperationToken | None = None,
        detach: bool = True,
        command: list[str] | None = None,
        args: list[str] | None = None,
    ) -> WorkloadExecStream | bytes | str:
        """
        Execute a command in a workload.

        Args:
            name:
                The name of the workload to execute the command in.
            namespace:
                The namespace of the workload.
            token:
                The operation token of the workload.
                If not specified, execute in the first executable container.
            detach:
                Whether to detach from the command.
            command:
                The command to execute.
                If not specified, use /bin/sh and implicitly attach.
            args:
                The arguments to pass to the command.

        Returns:
            If detach is False, return a WorkloadExecStream.
            otherwise, return the output of the command as a byte string or string.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to execute the command.

        """
        raise NotImplementedError

    @_default_args
    def inspect(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        async_mode: bool | None = None,
    ) -> str | None:
        """
        Inspect a workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            The inspection result. None if not found.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to inspect.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._inspect,
                    name,
                    namespace,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous workload inspect failed."
                raise OperationError(msg) from e
        else:
            return self._inspect(name, namespace)

    @abstractmethod
    def _inspect(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
    ) -> str | None:
        """
        Inspect a workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.

        Returns:
            The inspection result. None if not found.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the workload fails to inspect.

        """
        raise NotImplementedError


class EndoscopicDeployer(Deployer):
    """
    Base class for endoscopic deployers.
    """

    async def async_endoscopic_logs(
        self,
        timestamps: bool = False,
        tail: int | None = None,
        since: int | None = None,
        follow: bool = False,
        async_mode: bool | None = None,
    ) -> AsyncGenerator[bytes | str, None, None] | bytes | str:
        """
        Asynchronously get the logs of the deployer itself.
        Only works in mirrored deployment mode.

        Args:
            timestamps:
                Show timestamps in the logs.
            tail:
                Number of lines to show from the end of the logs.
            since:
                Show logs since the given epoch in seconds.
            follow:
                Whether to follow the logs.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            The logs as a byte string or a generator yielding byte strings if follow is True.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the deployer fails to get logs.

        """

        def run_sync_gen(f: bool) -> Generator[bytes | str, None, None] | bytes | str:
            return self.endoscopic_logs(
                timestamps=timestamps,
                tail=tail,
                since=since,
                follow=f,
                async_mode=async_mode,
            )

        if not follow:
            return run_sync_gen(False)

        async def async_gen() -> AsyncGenerator[bytes | str, None, None]:
            loop = asyncio.get_event_loop()
            sync_gen = await loop.run_in_executor(self.pool, run_sync_gen, True)
            with contextlib.closing(sync_gen) as gen:
                for chunk in gen:
                    yield chunk

        return async_gen()

    @_default_args
    def endoscopic_logs(
        self,
        timestamps: bool = False,
        tail: int | None = None,
        since: int | None = None,
        follow: bool = False,
        async_mode: bool | None = None,
    ) -> Generator[bytes | str, None, None] | bytes | str:
        """
        Get the logs of the deployer itself.
        Only works in mirrored deployment mode.

        Args:
            timestamps:
                Show timestamps in the logs.
            tail:
                Number of lines to show from the end of the logs.
            since:
                Show logs since the given epoch in seconds.
            follow:
                Whether to follow the logs.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            The logs as a byte string or a generator yielding byte strings if follow is True.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the deployer fails to get logs.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._endoscopic_logs,
                    timestamps,
                    tail,
                    since,
                    follow,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous endoscopic logs failed."
                raise OperationError(msg) from e
        else:
            return self._endoscopic_logs(timestamps, tail, since, follow)

    @abstractmethod
    def _endoscopic_logs(
        self,
        timestamps: bool = False,
        tail: int | None = None,
        since: int | None = None,
        follow: bool = False,
    ) -> Generator[bytes | str, None, None] | bytes | str:
        """
        Get the logs of the deployer itself.
        Only works in mirrored deployment mode.

        Args:
            timestamps:
                Show timestamps in the logs.
            tail:
                Number of lines to show from the end of the logs.
            since:
                Show logs since the given epoch in seconds.
            follow:
                Whether to follow the logs.

        Returns:
            The logs as a byte string or a generator yielding byte strings if follow is True.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the deployer fails to get logs.

        """
        raise NotImplementedError

    @_default_args
    def endoscopic_exec(
        self,
        detach: bool = True,
        command: list[str] | None = None,
        args: list[str] | None = None,
        async_mode: bool | None = None,
    ) -> WorkloadExecStream | bytes | str:
        """
        Execute a command in the deployer itself.
        Only works in mirrored deployment mode.

        Args:
            detach:
                Whether to detach from the command.
            command:
                The command to execute.
                If not specified, use /bin/sh and implicitly attach.
            args:
                The arguments to pass to the command.
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            If detach is False, return a WorkloadExecStream.
            otherwise, return the output of the command as a byte string or string.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the deployer fails to execute the command.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._endoscopic_exec,
                    detach,
                    command,
                    args,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous endoscopic exec failed."
                raise OperationError(msg) from e
        else:
            return self._endoscopic_exec(detach, command, args)

    @abstractmethod
    def _endoscopic_exec(
        self,
        detach: bool = True,
        command: list[str] | None = None,
        args: list[str] | None = None,
    ) -> WorkloadExecStream | bytes | str:
        """
        Execute a command in the deployer itself.
        Only works in mirrored deployment mode.

        Args:
            detach:
                Whether to detach from the command.
            command:
                The command to execute.
                If not specified, use /bin/sh and implicitly attach.
            args:
                The arguments to pass to the command.

        Returns:
            If detach is False, return a WorkloadExecStream.
            otherwise, return the output of the command as a byte string or string.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the deployer fails to execute the command.

        """
        raise NotImplementedError

    def endoscopic_inspect(
        self,
        async_mode: bool | None = None,
    ) -> str:
        """
        Inspect the deployer itself.
        Only works in mirrored deployment mode.

        Args:
            async_mode:
                Whether to execute in a separate thread.

        Returns:
            The inspection result.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the deployer fails to execute the command.

        """
        if async_mode:
            try:
                future = self.pool.submit(
                    self._endoscopic_inspect,
                )
                return future.result()
            except OperationError:
                raise
            except Exception as e:
                msg = "Asynchronous endoscopic inspect failed."
                raise OperationError(msg) from e
        else:
            return self._endoscopic_inspect()

    @abstractmethod
    def _endoscopic_inspect(self) -> str:
        """
        Inspect the deployer itself.
        Only works in mirrored deployment mode.

        Returns:
            The inspection result.

        Raises:
            UnsupportedError:
                If the deployer is not supported in the current environment.
            OperationError:
                If the deployer fails to execute the command.

        """
        raise NotImplementedError
