from __future__ import annotations as __future_annotations__

import contextlib
import io
import json
import logging
import os
import socket
import sys
import tarfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from math import ceil
from pathlib import Path
from typing import TYPE_CHECKING, Any

import docker
import docker.errors
import docker.models.containers
import docker.models.images
import docker.models.volumes
import docker.types
from cachetools.func import ttl_cache
from dataclasses_json import dataclass_json
from gpustack_runner import split_image
from tqdm import tqdm

from .. import envs
from ..detector import ManufacturerEnum
from ..logging import debug_log_exception, debug_log_warning
from .__hostfs__ import (
    _INFINIBAND_DEV_PATH,
    has_host_infiniband_devices,
    is_host_root_mount_path,
    mount_paths_overlap,
    normalize_mount_path,
)
from .__types__ import (
    DEFAULT_TERMINATION_GRACE_PERIOD_SECONDS,
    UNKNOWN_RUNTIME_ENV,
    AcceleratorInjection,
    Container,
    ContainerCheck,
    ContainerEnv,
    ContainerImagePullPolicyEnum,
    ContainerMountModeEnum,
    ContainerProfileEnum,
    ContainerRestartPolicyEnum,
    EndoscopicDeployer,
    OperationError,
    UnsupportedError,
    WorkloadExecStream,
    WorkloadName,
    WorkloadNamespace,
    WorkloadOperationToken,
    WorkloadPlan,
    WorkloadStatus,
    WorkloadStatusOperation,
    WorkloadStatusStateEnum,
    _pid_namespace,
    parse_container_exit,
)
from .__utils__ import (
    HCCL_TOPO_FILE_PATH_ENV,
    _MiB,
    adjust_image_with_envs,
    bytes_to_human_readable,
    compute_container_spec_hash,
    inject_default_env_var,
    isexception,
    parse_resource_values,
    safe_json,
    sensitive_env_var,
)
from .cdi import dump_config as cdi_dump_config
from .cdi.ascend import (
    is_a5_arch_family as is_ascend_a5_arch_family,
)
from .cdi.ascend import (
    resolve_a5_conditional_mounts as resolve_ascend_a5_conditional_mounts,
)
from .cdi.ascend import (
    resolve_ascend_driver_mount,
    workload_uses_ascend_a5,
)
from .cdi.ascend import (
    warn_incompatible_ranktable as warn_incompatible_ascend_ranktable,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

logger = logging.getLogger(__name__)
clogger = logger.getChild("conversion")


def _set_resource_runtime(create_options: dict[str, Any], resource_key: str) -> None:
    """
    Select the Docker runtime registered for an accelerator resource.

    Args:
        create_options: Docker container creation options to update.
        resource_key: Resource key being injected into the container.

    Raises:
        OperationError: If two resource keys require different Docker runtimes.

    """
    runtime = envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_DOCKER_RUNTIME.get(
        resource_key,
    )
    if not runtime:
        return
    existing = create_options.get("runtime")
    if existing and existing != runtime:
        msg = f"Cannot use Docker runtimes {existing} and {runtime} in one container"
        raise OperationError(msg)
    create_options["runtime"] = runtime


def _set_resource_runtimes(
    create_options: dict[str, Any],
    runtime_envs: list[str],
) -> None:
    """Select Docker runtimes for resolved accelerator environment variables."""
    mapped_runtime_envs = [
        runtime_env
        for resource_key, runtime_env in envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES.items()
        if runtime_env in runtime_envs
        and envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_DOCKER_RUNTIME.get(
            resource_key,
        )
    ]
    unmapped_runtime_envs = sorted(set(runtime_envs) - set(mapped_runtime_envs))
    if mapped_runtime_envs and unmapped_runtime_envs:
        msg = (
            "Cannot combine devices that require a mapped Docker runtime with "
            f"unmapped accelerator environment variables: {unmapped_runtime_envs}"
        )
        raise OperationError(msg)
    for (
        resource_key,
        runtime_env,
    ) in envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES.items():
        if runtime_env in mapped_runtime_envs:
            _set_resource_runtime(create_options, resource_key)


def _resolve_resource_runtime_envs(
    deployer: Any,
    resource_key: str,
) -> list[str] | None:
    """Resolve a resource key to runtime visible device environment variables."""
    if (
        resource_key
        in envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES
    ):
        return [
            envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES[
                resource_key
            ],
        ]
    if resource_key == envs.GPUSTACK_RUNTIME_DEPLOY_AUTOMAP_RESOURCE_KEY:
        return deployer.get_runtime_envs()
    return None


_LABEL_WORKLOAD = f"{envs.GPUSTACK_RUNTIME_DEPLOY_LABEL_PREFIX}/workload"
_LABEL_COMPONENT = f"{envs.GPUSTACK_RUNTIME_DEPLOY_LABEL_PREFIX}/component"
_LABEL_COMPONENT_NAME = f"{_LABEL_COMPONENT}-name"
_LABEL_COMPONENT_INDEX = f"{_LABEL_COMPONENT}-index"
_LABEL_COMPONENT_HEAL_PREFIX = f"{_LABEL_COMPONENT}-heal"
_LABEL_TERMINATION_GRACE_PERIOD_SECONDS = (
    f"{envs.GPUSTACK_RUNTIME_DEPLOY_LABEL_PREFIX}/termination-grace-period-seconds"
)
_LABEL_SPEC_HASH = f"{envs.GPUSTACK_RUNTIME_DEPLOY_LABEL_PREFIX}/spec-hash"


@dataclass_json
@dataclass
class DockerWorkloadPlan(WorkloadPlan):
    """
    Workload plan implementation for Docker containers.

    Attributes:
        pause_image (str):
            Image used for the pause container.
        unhealthy_restart_image (str):
            Image used for unhealthy restart container.
        namespace (str | None):
            Namespace of the workload.
        name (str):
            Name of the workload,
            it should be unique in the deployer.
        labels (dict[str, str] | None):
            Labels to attach to the workload.
        host_network (bool):
            Indicates if the containers of the workload use the host network.
        host_ipc (bool):
            Indicates if the containers of the workload use the host IPC.
        host_pid (bool | None):
            Indicates if the containers of the workload use the host PID namespace.
            Unset derives from the workload's devices, e.g. workloads using
            Ascend A5 (Ascend 950) devices enable it.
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
        containers (list[tuple[int, Container]] | None):
            List of containers in the workload.
            It must contain at least one "RUN" profile container.

    """

    pause_image: str = envs.GPUSTACK_RUNTIME_DOCKER_PAUSE_IMAGE
    """
    Image used for the pause container.
    """
    unhealthy_restart_image: str = envs.GPUSTACK_RUNTIME_DOCKER_UNHEALTHY_RESTART_IMAGE
    """
    Image used for unhealthy restart container.
    """

    def validate_and_default(self):
        """
        Validate and set defaults for the workload plan.

        Raises:
            ValueError:
                If the workload plan is invalid.

        """
        if self.labels is None:
            self.labels = {}
        if self.containers is None:
            self.containers = []

        self.labels[_LABEL_WORKLOAD] = self.name

        # Default and validate in the base class.
        super().validate_and_default()

        # Reject Kubernetes-only PVC mounts before creating any resources.
        for c in self.containers:
            for m in c.mounts or []:
                if claim_name := m.claim_name:
                    msg = f"PersistentVolumeClaim mount '{claim_name}' is not supported by the Docker deployer."
                    raise UnsupportedError(msg)

        # Carry the termination grace period on the containers,
        # as the Docker models layer cannot express a create time stop timeout.
        self.labels[_LABEL_TERMINATION_GRACE_PERIOD_SECONDS] = str(
            self.termination_grace_period_seconds,
        )

        # Adjust images.
        self.pause_image = adjust_image_with_envs(self.pause_image)
        self.unhealthy_restart_image = adjust_image_with_envs(
            self.unhealthy_restart_image,
        )


@dataclass_json
@dataclass
class DockerWorkloadStatus(WorkloadStatus):
    """
    Workload status implementation for Docker containers.
    """

    _d_containers: list[docker.models.containers.Container] | None = field(
        default=None,
        repr=False,
        metadata={
            "dataclasses_json": {
                "exclude": lambda _: True,
                "encoder": lambda _: None,
                "decoder": lambda _: [],
            },
        },
    )
    """
    List of Docker containers in the workload,
    internal use only.
    """

    @staticmethod
    def parse_state(
        d_containers: list[docker.models.containers.Container],
    ) -> WorkloadStatusStateEnum:
        """
        Parse the state of the workload based on the status of its containers.

        Args:
            d_containers:
                List of Docker containers in the workload.

        Returns:
            The state of the workload.

        """
        d_init_containers: list[docker.models.containers.Container] = []
        d_run_containers: list[docker.models.containers.Container] = []
        for c in d_containers:
            if c.labels.get(_LABEL_COMPONENT) == "init":
                d_init_containers.append(c)
            elif c.labels.get(_LABEL_COMPONENT) == "run":
                d_run_containers.append(c)

        if not d_run_containers:
            if not d_init_containers:
                return WorkloadStatusStateEnum.UNKNOWN
            return WorkloadStatusStateEnum.INACTIVE

        d_run_state = WorkloadStatusStateEnum.RUNNING
        for cr in d_run_containers:
            if cr.status == "dead":
                return WorkloadStatusStateEnum.FAILED
            if cr.status == "exited":
                if cr.attrs["State"].get("ExitCode", 1) != 0:
                    return (
                        WorkloadStatusStateEnum.FAILED
                        if not _has_restart_policy(cr)
                        else WorkloadStatusStateEnum.UNHEALTHY
                    )
                return WorkloadStatusStateEnum.INACTIVE
            if cr.status == "paused":
                return WorkloadStatusStateEnum.INACTIVE
            if cr.status in ["restarting", "removing"]:
                return WorkloadStatusStateEnum.UNHEALTHY
            if cr.status == "created":
                d_run_state = WorkloadStatusStateEnum.PENDING
            else:
                health = cr.attrs["State"].get("Health", {})
                if health and health.get("Status", "healthy") not in ["healthy", ""]:
                    return WorkloadStatusStateEnum.UNHEALTHY

        d_init_state = None
        for ci in d_init_containers or []:
            if ci.status == "dead":
                return WorkloadStatusStateEnum.FAILED
            if ci.status == "exited":
                if ci.attrs["State"].get("ExitCode", 1) != 0:
                    return (
                        WorkloadStatusStateEnum.FAILED
                        if not _has_restart_policy(ci)
                        else WorkloadStatusStateEnum.UNHEALTHY
                    )
            elif ci.status in ["paused", "removing"]:
                if _has_restart_policy(ci):
                    return WorkloadStatusStateEnum.UNHEALTHY
            elif ci.status == "restarting":
                if _has_restart_policy(ci):
                    return WorkloadStatusStateEnum.UNHEALTHY
                d_init_state = WorkloadStatusStateEnum.INITIALIZING
            elif ci.status == "created":
                return WorkloadStatusStateEnum.PENDING
            elif not _has_restart_policy(ci):
                d_init_state = WorkloadStatusStateEnum.INITIALIZING

        return d_init_state or d_run_state

    def __init__(
        self,
        name: WorkloadName,
        d_containers: list[docker.models.containers.Container],
        **kwargs,
    ):
        created_at = d_containers[0].attrs["Created"]
        labels = {
            k: v
            for k, v in d_containers[0].labels.items()
            if not k.startswith(f"{envs.GPUSTACK_RUNTIME_DEPLOY_LABEL_PREFIX}/")
        }

        super().__init__(
            name=name,
            created_at=created_at,
            labels=labels,
            **kwargs,
        )

        self._d_containers = d_containers

        for c in d_containers:
            op = WorkloadStatusOperation(
                name=c.labels.get(_LABEL_COMPONENT_NAME, "") or c.name,
                token=c.attrs.get("Id", "") or c.name,
            )
            match c.labels.get(_LABEL_COMPONENT):
                case "init":
                    if c.status == "running" and _has_restart_policy(c):
                        self.executable.append(op)
                    self.loggable.append(op)
                case "run":
                    self.executable.append(op)
                    self.loggable.append(op)

            exit_ = parse_container_exit(c, _LABEL_COMPONENT_NAME)
            if exit_ is not None:
                self.exits.append(exit_)
                if exit_.reason and not self.state_message:
                    self.state_message = exit_.message or exit_.reason

        self.state = self.parse_state(d_containers)


_NAME = "docker"
"""
Name of the Docker deployer.
"""


class DockerDeployer(EndoscopicDeployer):
    """
    Deployer implementation for Docker containers.
    """

    _client: docker.DockerClient | None = None
    """
    Client for interacting with the Docker daemon.
    """
    _mutate_create_options: Callable[[dict[str, Any]], dict[str, Any]] | None = None
    """
    Function to handle mirrored deployment, internal use only.
    """

    @staticmethod
    @ttl_cache(maxsize=1, ttl=60)
    def is_supported() -> bool:
        """
        Check if Docker is supported in the current environment.

        Returns:
            True if supported, False otherwise.

        """
        supported = False
        if envs.GPUSTACK_RUNTIME_DEPLOY.lower() not in ("auto", _NAME):
            return supported

        client = DockerDeployer._get_client(timeout=3)
        if client:
            try:
                supported = client.ping()
                if envs.GPUSTACK_RUNTIME_LOG_EXCEPTION:
                    version_info = client.version()
                    logger.debug(
                        "Connected to Docker API server: %s",
                        version_info,
                    )
            except docker.errors.APIError as e:
                if not isexception(e, FileNotFoundError):
                    debug_log_exception(
                        logger,
                        "Failed to connect to Docker API server",
                    )

        return supported

    @staticmethod
    def _get_client(**kwargs) -> docker.DockerClient | None:
        """
        Return a Docker client.

        Args:
            **kwargs:
                Additional arguments to pass to docker.from_env().

        Returns:
            A Docker client if available, None otherwise.

        """
        client = None

        try:
            with (
                Path(os.devnull).open("w") as dev_null,
                contextlib.redirect_stdout(dev_null),
                contextlib.redirect_stderr(dev_null),
            ):
                os_env = os.environ.copy()
                if envs.GPUSTACK_RUNTIME_DOCKER_HOST:
                    os_env["DOCKER_HOST"] = envs.GPUSTACK_RUNTIME_DOCKER_HOST
                client = docker.from_env(environment=os_env, **kwargs)
        except docker.errors.DockerException as e:
            if not isexception(e, FileNotFoundError):
                debug_log_exception(logger, "Failed to get Docker client")

        return client

    @staticmethod
    def _supported(func):
        """
        Decorator to check if Docker is supported in the current environment.

        """

        def wrapper(self, *args, **kwargs):
            if not self.is_supported():
                msg = "Docker is not supported in the current environment."
                raise UnsupportedError(msg)
            return func(self, *args, **kwargs)

        return wrapper

    def _create_ephemeral_volumes(self, workload: DockerWorkloadPlan) -> dict[str, str]:
        """
        Create ephemeral volumes for the workload.

        Returns:
            A mapping from configured volume name to actual volume name.

        Raises:
            OperationError:
                If the ephemeral volumes fail to create.

        """
        # Map configured ephemeral volume name to actual volume name.
        ephemeral_volume_name_mapping: dict[str, str] = {
            ev: f"{workload.name}-{ev}"
            for c in workload.containers
            for m in c.mounts or []
            if (ev := m.ephemeral_volume)
        }
        if not ephemeral_volume_name_mapping:
            return ephemeral_volume_name_mapping

        # Create volumes.
        try:
            for n in ephemeral_volume_name_mapping.values():
                self._client.volumes.create(
                    name=n,
                    driver="local",
                    labels=workload.labels,
                )
                logger.debug("Created volume %s", n)
        except docker.errors.APIError as e:
            msg = f"Failed to create ephemeral volumes{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return ephemeral_volume_name_mapping

    @staticmethod
    def _get_registry_auth_from_envs(
        running_envs: list[ContainerEnv] | None = None,
    ) -> dict | None:
        usernm = passwd = None
        for e in running_envs or []:
            if e.name == "GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_USERNAME":
                usernm = e.value
            elif (
                e.name == "GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_PASSWORD"
            ):
                passwd = e.value
            if usernm and passwd:
                break

        usernm = (
            usernm or envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_USERNAME
        )
        passwd = (
            passwd or envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_PASSWORD
        )

        return {"username": usernm, "password": passwd} if usernm and passwd else None

    def _pull_image(
        self,
        image: str,
        running_envs: list[ContainerEnv] | None = None,
    ) -> docker.models.images.Image:
        try:
            logger.info("Pulling image %s", image)

            repo, tag = split_image(image, fill_blank_tag=True)
            auth_config = self._get_registry_auth_from_envs(running_envs)

            logs = self._client.api.pull(
                repo,
                tag=tag,
                stream=True,
                decode=True,
                auth_config=auth_config,
            )
            _print_pull_logs(logs, image, tag)

            logger.info("Pulled image %s", image)

            sep = "@" if tag.startswith("sha256:") else ":"
            return self._client.images.get(f"{repo}{sep}{tag}")
        except json.decoder.JSONDecodeError as e:
            msg = f"Failed to pull image {image}, invalid response"
            raise OperationError(msg) from e
        except docker.errors.APIError as e:
            if "no unqualified-search registries are defined" not in str(e):
                msg = f"Failed to pull image {image}{_detail_api_call_error(e)}"
                raise OperationError(msg) from e
            return self._pull_image(f"docker.io/{image}", running_envs)

    def _get_image(
        self,
        image: str,
        policy: ContainerImagePullPolicyEnum | None = None,
        running_envs: list[ContainerEnv] | None = None,
    ) -> docker.models.images.Image:
        """
        Get image.

        Args:
            image:
                The image to get.
            policy:
                The image pull policy.
                If not specified, defaults to IF_NOT_PRESENT.
            running_envs:
                The envs for container running.

        Returns:
            The image object.

        Raises:
            OperationError:
                If the image fails to get.

        """
        if not policy:
            policy = ContainerImagePullPolicyEnum.IF_NOT_PRESENT

        try:
            if policy == ContainerImagePullPolicyEnum.ALWAYS:
                return self._pull_image(image, running_envs)
        except docker.errors.APIError as e:
            msg = f"Failed to get image {image}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        try:
            return self._client.images.get(image)
        except docker.errors.ImageNotFound:
            if policy == ContainerImagePullPolicyEnum.NEVER:
                raise
            return self._pull_image(image, running_envs)
        except docker.errors.APIError as e:
            msg = f"Failed to get image {image}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

    @staticmethod
    def _container_name(
        workload_name: WorkloadName,
        profile: ContainerProfileEnum,
        index: int,
    ) -> str:
        return f"{workload_name}-{profile.lower()}-{index}"

    @staticmethod
    def _container_matches_spec(
        container: docker.models.containers.Container,
        spec_hash: str,
    ) -> bool:
        return (getattr(container, "labels", None) or {}).get(
            _LABEL_SPEC_HASH,
        ) == spec_hash

    @staticmethod
    def _remove_container(
        container: docker.models.containers.Container,
        *,
        drain: bool = False,
        grace_period_seconds: int | None = None,
    ):
        if drain:
            _stop_containers(
                [container],
                _termination_grace_period_seconds([container], grace_period_seconds),
            )
        try:
            container.remove(force=True)
        except docker.errors.NotFound:
            return
        except Exception as e:
            msg = f"Failed to remove container {container.name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

    @staticmethod
    def _teardown_containers(
        d_containers: list[docker.models.containers.Container],
        grace_period_seconds: int | None = None,
    ):
        # Remove the unhealthy restart container first,
        # otherwise it restarts the containers draining below.
        for c in d_containers:
            if (getattr(c, "labels", None) or {}).get(
                _LABEL_COMPONENT,
            ) == "unhealthy-restart":
                try:
                    c.remove(force=True)
                except docker.errors.NotFound:
                    continue
        # Then drain the non-pause containers concurrently,
        # so each of them gets the whole grace period,
        # and remove them.
        d_drain_containers = [
            c
            for c in d_containers
            if (getattr(c, "labels", None) or {}).get(_LABEL_COMPONENT)
            not in ("pause", "unhealthy-restart")
        ]
        _stop_containers(
            d_drain_containers,
            _termination_grace_period_seconds(d_containers, grace_period_seconds),
        )
        for c in d_drain_containers:
            try:
                c.remove(force=True)
            except docker.errors.NotFound:  # noqa: PERF203
                continue
        # Finally remove the pause containers,
        # which hold the namespaces shared by the above containers.
        for c in d_containers:
            if (getattr(c, "labels", None) or {}).get(_LABEL_COMPONENT) == "pause":
                try:
                    c.remove(force=True)
                except docker.errors.NotFound:
                    continue

    def _remove_unhealthy_restart_container(self, workload_name: WorkloadName):
        container_name = f"{workload_name}-unhealthy-restart"
        try:
            existing = self._client.containers.get(container_name)
        except docker.errors.NotFound:
            return
        except docker.errors.APIError as e:
            msg = f"Failed to confirm whether container {container_name} exists{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        self._remove_container(existing)

    def _reuse_or_remove_container(
        self,
        workload_name: WorkloadName,
        container_name: str,
        spec_hash: str,
    ) -> docker.models.containers.Container | None:
        try:
            existing = self._client.containers.get(container_name)
        except docker.errors.NotFound:
            return None
        except docker.errors.APIError as e:
            msg = f"Failed to confirm whether container {container_name} exists{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        if self._container_matches_spec(existing, spec_hash):
            return existing

        logger.info(
            "Container %s drifted from desired spec, recreating",
            container_name,
        )
        self._remove_unhealthy_restart_container(workload_name)
        self._remove_container(existing, drain=True)
        return None

    def _remove_workload_containers(
        self,
        name: WorkloadName,
        existing: list[docker.models.containers.Container] | None = None,
        grace_period_seconds: int | None = None,
    ):
        list_options = {
            "filters": {
                "label": [
                    f"{_LABEL_WORKLOAD}={name}",
                    _LABEL_COMPONENT,
                ],
            },
        }
        try:
            d_containers = list(
                self._client.containers.list(
                    all=True,
                    **list_options,
                ),
            )
        except docker.errors.APIError as e:
            msg = f"Failed to list containers for workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        seen_ids = {getattr(c, "id", None) for c in d_containers}
        for c in existing or []:
            cid = getattr(c, "id", None)
            if cid is None or cid not in seen_ids:
                d_containers.append(c)
                seen_ids.add(cid)

        try:
            self._teardown_containers(d_containers, grace_period_seconds)
        except Exception as e:
            msg = f"Failed to remove containers for workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

    def _remove_stale_containers(
        self,
        name: WorkloadName,
        desired_names: set[str],
    ):
        list_options = {
            "filters": {
                "label": [
                    f"{_LABEL_WORKLOAD}={name}",
                    _LABEL_COMPONENT,
                ],
            },
        }
        try:
            d_containers = self._client.containers.list(
                all=True,
                **list_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to list containers for workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        stale_containers = [
            c
            for c in d_containers
            if (getattr(c, "labels", None) or {}).get(_LABEL_COMPONENT)
            not in ("pause", "unhealthy-restart")
            and (getattr(c, "name", "") or "").lstrip("/") not in desired_names
        ]
        if not stale_containers:
            return
        self._remove_unhealthy_restart_container(name)
        _stop_containers(
            stale_containers,
            _termination_grace_period_seconds(d_containers, None),
        )
        for c in stale_containers:
            self._remove_container(c)

    def _create_pause_container(
        self,
        workload: DockerWorkloadPlan,
    ) -> docker.models.containers.Container:
        """
        Create the pause container for the workload.

        Returns:
            The pause container object.

        Raises:
            OperationError:
                If the pause container fails to create.

        """
        container_name = f"{workload.name}-pause"
        privileged = any(
            c.execution.privileged
            for c in workload.containers
            if c.profile == ContainerProfileEnum.RUN and c.execution
        )
        security_opt = [
            "no-new-privileges",
        ]

        create_options: dict[str, Any] = {
            "name": container_name,
            "restart_policy": {"Name": "no"},
            "network_mode": "bridge",
            "ipc_mode": "shareable",
            "oom_score_adj": -998,
            "privileged": privileged,
            "security_opt": security_opt,
            "labels": {
                **workload.labels,
                _LABEL_COMPONENT: "pause",
            },
        }

        if workload.host_network:
            create_options["network_mode"] = "host"
        else:
            create_options["hostname"] = workload.name
            port_mapping: dict[str, int] = {
                # <internal port>/<protocol>: <external port>
                f"{p.internal}/{p.protocol.lower()}": p.external or p.internal
                for c in workload.containers
                if c.profile == ContainerProfileEnum.RUN
                for p in c.ports or []
            }
            if port_mapping:
                create_options["ports"] = port_mapping

        if workload.host_ipc:
            create_options["ipc_mode"] = "host"
        elif workload.shm_size:
            create_options["shm_size"] = workload.shm_size

        spec_hash = compute_container_spec_hash(
            image=workload.pause_image,
            create_options=create_options,
            ignored_label=_LABEL_SPEC_HASH,
        )
        create_options["labels"][_LABEL_SPEC_HASH] = spec_hash

        try:
            container = self._client.containers.get(container_name)
        except docker.errors.NotFound:
            pass
        except docker.errors.APIError as e:
            msg = f"Failed to confirm whether container {container_name} exists{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            if self._container_matches_spec(container, spec_hash):
                return container
            logger.info(
                "Pause container %s drifted from desired spec, recreating workload containers",
                container_name,
            )
            self._remove_workload_containers(workload.name, existing=[container])

        if envs.GPUSTACK_RUNTIME_DEPLOY_PRINT_CONVERSION:
            clogger.info(
                f"Creating pause container %s with options:{os.linesep}%s",
                container_name,
                safe_json(create_options, indent=2),
            )

        try:
            d_container = self._client.containers.create(
                image=self._get_image(workload.pause_image),
                detach=True,
                **create_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to create container {container_name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            return d_container

    def _create_unhealthy_restart_container(
        self,
        workload: DockerWorkloadPlan,
    ) -> docker.models.containers.Container | None:
        """
        Create the unhealthy restart container for the workload if needed.

        Returns:
            The unhealthy restart container object if created, None otherwise.

        Raises:
            OperationError:
                If the unhealthy restart container fails to create.

        """
        # Check if the first check of any RUN container has teardown enabled.
        enabled = any(
            c.checks[0].teardown
            for c in workload.containers
            if c.profile == ContainerProfileEnum.RUN and c.checks
        )
        container_name = f"{workload.name}-unhealthy-restart"
        if not enabled:
            self._remove_unhealthy_restart_container(workload.name)
            return None

        host_socket_path = None
        if envs.GPUSTACK_RUNTIME_DOCKER_HOST.startswith("http+unix://"):
            host_socket_path = envs.GPUSTACK_RUNTIME_DOCKER_HOST[len("http+unix://") :]
        elif envs.GPUSTACK_RUNTIME_DOCKER_HOST.startswith("unix://"):
            host_socket_path = envs.GPUSTACK_RUNTIME_DOCKER_HOST[len("unix://") :]
        if host_socket_path and not host_socket_path.startswith("/"):
            host_socket_path = f"/{host_socket_path}"

        create_options: dict[str, Any] = {
            "name": container_name,
            "restart_policy": {"Name": "always"},
            "network_mode": "none",
            "labels": {
                **workload.labels,
                _LABEL_COMPONENT: "unhealthy-restart",
            },
            "environment": [
                f"AUTOHEAL_CONTAINER_LABEL={_LABEL_COMPONENT_HEAL_PREFIX}-{workload.name}",
            ],
        }
        if host_socket_path:
            create_options["volumes"] = (
                [
                    f"{host_socket_path}:/var/run/docker.sock",
                ],
            )
        elif envs.GPUSTACK_RUNTIME_DOCKER_HOST:
            create_options["environment"].append(
                f"DOCKER_SOCK={envs.GPUSTACK_RUNTIME_DOCKER_HOST}",
            )

        spec_hash = compute_container_spec_hash(
            image=workload.unhealthy_restart_image,
            create_options=create_options,
            ignored_label=_LABEL_SPEC_HASH,
        )
        create_options["labels"][_LABEL_SPEC_HASH] = spec_hash

        try:
            d_container = self._client.containers.get(container_name)
        except docker.errors.NotFound:
            pass
        except docker.errors.APIError as e:
            msg = f"Failed to confirm whether container {container_name} exists{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            if self._container_matches_spec(d_container, spec_hash):
                return d_container
            logger.info(
                "Unhealthy restart container %s drifted from desired spec, recreating",
                container_name,
            )
            self._remove_container(d_container)

        if envs.GPUSTACK_RUNTIME_DEPLOY_PRINT_CONVERSION:
            clogger.info(
                f"Creating unhealthy restart container %s with options:{os.linesep}%s",
                container_name,
                safe_json(create_options, indent=2),
            )

        try:
            d_container = self._client.containers.create(
                image=self._get_image(workload.unhealthy_restart_image),
                detach=True,
                **create_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to create container {container_name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            return d_container

    @staticmethod
    def _append_container_mounts(
        create_options: dict[str, Any],
        c: Container,
        ephemeral_volume_name_mapping: dict[str, str],
    ):
        """
        Append (bind) mounts into the create_options.
        """
        mount_binding: list[docker.types.Mount] = []

        if files := c.files:
            for f in files:
                binding = docker.types.Mount(
                    type="bind",
                    source="",
                    target="",
                )

                if f.content is None and f.path:
                    # Host file, bind directly.
                    binding["Source"] = f.path
                    binding["Target"] = f.path
                else:
                    continue

                if f.mode < 0o600:
                    binding["ReadOnly"] = True

                mount_binding.append(binding)

        if mounts := c.mounts:
            for m in mounts:
                if m.claim_name:
                    msg = f"PersistentVolumeClaim mount '{m.claim_name}' is not supported by the Docker deployer."
                    raise UnsupportedError(msg)

                binding = docker.types.Mount(
                    type="volume",
                    source="",
                    target="",
                )

                if ephemeral := m.ephemeral_volume:
                    # Ephemeral volume, use the created volume.
                    binding["Source"] = ephemeral_volume_name_mapping.get(
                        ephemeral,
                        ephemeral,
                    )
                    binding["Target"] = f"/{m.path.lstrip('/')}"
                    # TODO(thxCode): support subpath.
                elif m.path:
                    # Host path, bind directly.
                    binding["Type"] = "bind"
                    binding["Source"] = m.host_path or m.path
                    binding["Target"] = m.path
                else:
                    continue

                if m.mode != ContainerMountModeEnum.RWX:
                    binding["ReadOnly"] = True

                mount_binding.append(binding)

        if mount_binding:
            create_options["mounts"] = mount_binding

    def _collect_ascend_hints(
        self,
        ren: str,
        resource_values: list[str],
        *,
        all_devices: bool,
        cdi: bool,
    ) -> tuple[bool, bool, str | None]:
        """
        Return ``(needs_driver_mount, needs_a5_mounts, hccl_topo_file_path)``
        for an Ascend runtime environment request.
        """
        if self.get_manufacturer(ren) != ManufacturerEnum.ASCEND:
            return False, False, None
        uses_a5 = any(
            is_ascend_a5_arch_family(family)
            for family in self.get_device_arch_families(
                ren,
                resource_values,
                all_devices=all_devices,
            )
        )
        needs_driver_mount = not cdi
        needs_a5_mounts = not cdi and uses_a5
        hccl_topo = self.get_hccl_topo_file_path(ren) if uses_a5 else None
        return needs_driver_mount, needs_a5_mounts, hccl_topo

    @staticmethod
    def _append_ascend_host_mounts(
        create_options: dict[str, Any],
        c: Container,
        *,
        include_driver: bool = False,
        include_a5_conditional: bool = False,
    ):
        """
        Append eligible read-only Ascend host mounts without overlapping any
        existing container mount, mirrored mount, or declared container file target.
        """
        host_paths: list[str] = []
        if include_driver and (driver_path := resolve_ascend_driver_mount()):
            host_paths.append(driver_path)
        if include_a5_conditional:
            host_paths.extend(resolve_ascend_a5_conditional_mounts())
        if not host_paths:
            return

        c_mounts: list[docker.types.Mount] = list(create_options.get("mounts") or [])
        existing_targets: list[str] = [
            target
            for m in c_mounts
            if (target := normalize_mount_path(m.get("Target")))
        ]
        if files := c.files:
            for f in files:
                if f.path and (
                    target := normalize_mount_path(f"/{f.path.lstrip('/')}")
                ):
                    existing_targets.append(target)

        for path in host_paths:
            if any(
                mount_paths_overlap(path, existing) for existing in existing_targets
            ):
                logger.debug(
                    "Skipping Ascend host mount %s: target overlaps existing mount or declared file",
                    path,
                )
                continue
            c_mounts.append(
                docker.types.Mount(
                    type="bind",
                    source=path,
                    target=path,
                    read_only=True,
                ),
            )
            existing_targets.append(normalize_mount_path(path))

        if c_mounts:
            create_options["mounts"] = c_mounts

    @staticmethod
    def _append_rdma_options(
        create_options: dict[str, Any],
        c: Container,
    ):
        """
        Append RDMA device nodes, IPC_LOCK capability, and unlimited memlock
        ulimit to container creation options when RDMA is enabled.
        """
        if not bool(getattr(c, "rdma", False)):
            return

        if has_host_infiniband_devices():
            c_devices: list[str] = list(create_options.get("devices") or [])
            existing_targets = {
                normalize_mount_path(sp[1] if len(sp) > 1 and sp[1] else sp[0])
                for d in c_devices
                if isinstance(d, str) and d.startswith("/")
                for sp in (d.split(":"),)
            }
            if normalize_mount_path(_INFINIBAND_DEV_PATH) not in existing_targets:
                c_devices.append(f"{_INFINIBAND_DEV_PATH}:{_INFINIBAND_DEV_PATH}:rwm")
                create_options["devices"] = c_devices

        c_cap_add: list[str] = list(create_options.get("cap_add") or [])
        if "IPC_LOCK" not in {cap.upper().removeprefix("CAP_") for cap in c_cap_add}:
            c_cap_add.append("IPC_LOCK")
        create_options["cap_add"] = c_cap_add

        c_ulimits: list[Any] = list(create_options.get("ulimits") or [])
        has_memlock = any(
            (
                (u.get("Name") or u.get("name") or "")
                if isinstance(u, dict)
                else (getattr(u, "name", "") or "")
            ).lower()
            == "memlock"
            for u in c_ulimits
        )
        if not has_memlock:
            c_ulimits.append(docker.types.Ulimit(name="memlock", soft=-1, hard=-1))
        create_options["ulimits"] = c_ulimits

    @staticmethod
    def _append_accelerator_injection(
        create_options: dict[str, Any],
        container: Container,
    ) -> None:
        """Apply a trusted Worker injection with fail-closed conflict checks."""
        injection: AcceleratorInjection | None = container.accelerator_injection
        if injection is None:
            return
        if injection.runtime_class:
            msg = "Docker does not support runtime_class in AcceleratorInjection"
            raise OperationError(
                msg,
            )

        environment = create_options.setdefault("environment", {})
        for item in injection.envs:
            if item.name in environment and environment[item.name] != item.value:
                msg = f"Accelerator injection environment conflicts with user environment: {item.name}"
                raise OperationError(
                    msg,
                )
            environment[item.name] = item.value

        mounts = list(create_options.get("mounts") or [])
        existing_targets = [
            normalize_mount_path(item.get("Target", ""))
            for item in mounts
            if item.get("Target")
        ]
        existing_targets.extend(
            normalize_mount_path(f"/{file.path.lstrip('/')}")
            for file in (getattr(container, "files", None) or ())
            if getattr(file, "path", None)
        )
        devices = list(create_options.get("devices") or [])
        existing_device_targets = []
        for item in devices:
            parts = item.split(":") if isinstance(item, str) else []
            if len(parts) >= 3:
                target = parts[1]
            elif len(parts) == 2 and set(parts[1]) <= set("rwm"):
                target = parts[0]
            elif len(parts) == 2:
                target = parts[1]
            elif parts:
                target = parts[0]
            else:
                continue
            existing_device_targets.append(normalize_mount_path(target))
        for item in injection.mounts:
            target = normalize_mount_path(item.path)
            if any(
                mount_paths_overlap(target, existing)
                for existing in existing_targets + existing_device_targets
            ):
                msg = f"Accelerator injection mount conflicts with user mount: {item.path}"
                raise OperationError(
                    msg,
                )
            host_path = item.host_path
            if not host_path:
                msg = f"Accelerator injection mount has no host path: {item.path}"
                raise OperationError(
                    msg,
                )
            mounts.append(
                docker.types.Mount(
                    type="bind",
                    source=host_path,
                    target=item.path,
                    read_only=item.mode != ContainerMountModeEnum.RWX,
                ),
            )
            existing_targets.append(target)
        if mounts:
            create_options["mounts"] = mounts

        for item in injection.devices:
            target = normalize_mount_path(item.container_path)
            if any(
                mount_paths_overlap(target, existing)
                for existing in existing_device_targets + existing_targets
            ):
                msg = f"Accelerator injection device conflicts with user device: {item.container_path}"
                raise OperationError(
                    msg,
                )
            devices.append(f"{item.host_path}:{item.container_path}:{item.permissions}")
            existing_device_targets.append(target)
        if devices:
            create_options["devices"] = devices

        if injection.channel == "cdi":
            requested_cdi = set(injection.cdi_devices)
            for request in create_options.get("device_requests") or ():
                if request.get("Driver") != "cdi":
                    continue
                existing_cdi = set(request.get("DeviceIDs") or ())
                overlap = requested_cdi.intersection(existing_cdi)
                if overlap:
                    raise OperationError(
                        "Accelerator injection CDI device conflicts with user CDI device: "
                        + ", ".join(sorted(overlap)),
                    )
            requests = list(create_options.get("device_requests") or [])
            requests.append(
                docker.types.DeviceRequest(
                    driver="cdi",
                    count=0,
                    device_ids=list(injection.cdi_devices),
                ),
            )
            create_options["device_requests"] = requests

        requested_runtime = injection.runtime
        existing_runtime = create_options.get("runtime")
        if requested_runtime:
            if existing_runtime and existing_runtime != requested_runtime:
                msg = f"Accelerator injection runtime conflicts with user runtime: {requested_runtime}"
                raise OperationError(
                    msg,
                )
            create_options["runtime"] = requested_runtime

    @staticmethod
    def _parameterize_healthcheck(
        chk: ContainerCheck,
    ) -> dict[str, Any]:
        """
        Parameterize health check for a container.

        Returns:
            A dictionary representing the health check configuration.

        Raises:
            ValueError:
                If the health check configuration is invalid.

        """
        healthcheck: dict[str, Any] = {
            "start_period": chk.delay * 1000000000,
            "interval": chk.interval * 1000000000,
            "timeout": chk.timeout * 1000000000,
            "retries": chk.retries,
        }

        configured = False
        for attr_k in ["execution", "tcp", "http", "https"]:
            attr_v = getattr(chk, attr_k, None)
            if not attr_v:
                continue
            configured = True
            match attr_k:
                case "execution":
                    if attr_v.command:
                        healthcheck["test"] = [
                            "CMD",
                            *attr_v.command,
                        ]
                case "tcp":
                    host = attr_v.host or "127.0.0.1"
                    port = attr_v.port or 80
                    healthcheck["test"] = [
                        "CMD",
                        "sh",
                        "-c",
                        f"if [ `command -v netstat` ]; then netstat -an | grep -w {port} >/dev/null || exit 1; elif [ `command -v nc` ]; then nc -z {host}:{port} >/dev/null || exit 1; else cat /etc/services | grep -w {port}/tcp >/dev/null || exit 1; fi",
                    ]
                case "http" | "https":
                    curl_options = "-fsSL -o /dev/null"
                    wget_options = "-q -O /dev/null"
                    if attr_k == "https":
                        curl_options += " -k"
                        wget_options += " --no-check-certificate"
                    if attr_v.headers:
                        for hk, hv in attr_v.headers.items():
                            curl_options += f" -H '{hk}: {hv}'"
                            wget_options += f" --header='{hk}: {hv}'"
                    url = f"{attr_k}://{attr_v.host or '127.0.0.1'}:{attr_v.port or 80}{attr_v.path or '/'}"
                    healthcheck["test"] = [
                        "CMD",
                        "sh",
                        "-c",
                        f"if [ `command -v curl` ]; then curl {curl_options} {url}; else wget {wget_options} {url}; fi",
                    ]
            break
        if not configured:
            msg = "Invalid health check configuration"
            raise ValueError(msg)

        return healthcheck

    @staticmethod
    def _upload_ephemeral_files(
        c: Container,
        container: docker.models.containers.Container,
    ):
        if not c.files:
            return

        f_tar = io.BytesIO()
        with tarfile.open(fileobj=f_tar, mode="w") as tar:
            for f in c.files:
                if f.content is None or not f.path:
                    continue
                fc_bytes = f.content.encode("utf-8")
                info = tarfile.TarInfo(name=f.path.lstrip("/"))
                info.size = len(fc_bytes)
                info.mode = f.mode
                tar.addfile(tarinfo=info, fileobj=io.BytesIO(fc_bytes))
        if f_tar.getbuffer().nbytes == 0:
            return

        f_tar.seek(0)
        uploaded = container.put_archive(
            path="/",
            data=f_tar.getvalue(),
        )
        if not uploaded:
            msg = f"Failed to upload ephemeral files to container {container.name}"
            raise OperationError(msg)

    def _create_containers(
        self,
        workload: DockerWorkloadPlan,
        ephemeral_volume_name_mapping: dict[str, str],
        pause_container: docker.models.containers.Container,
    ) -> (
        list[docker.models.containers.Container],
        list[docker.models.containers.Container],
    ):
        """
        Create init and run containers for the workload.


        Returns:
            A tuple of two lists: (init containers, run containers).

        Raises:
            OperationError:
                If the containers fail to create.

        """
        d_init_containers: list[docker.models.containers.Container] = []
        d_run_containers: list[docker.models.containers.Container] = []

        pause_container_namespace = f"container:{pause_container.id}"
        uses_ascend_a5 = workload_uses_ascend_a5(self, workload)
        for ci, c in enumerate(workload.containers):
            container_name = self._container_name(workload.name, c.profile, ci)
            detach = c.profile == ContainerProfileEnum.RUN

            create_options: dict[str, Any] = {
                "name": container_name,
                "network_mode": pause_container_namespace,
                "ipc_mode": pause_container_namespace,
                "labels": {
                    **workload.labels,
                    _LABEL_COMPONENT: f"{c.profile.lower()}",
                    _LABEL_COMPONENT_NAME: c.name,
                    _LABEL_COMPONENT_INDEX: str(ci),
                },
            }

            if not workload.host_ipc and workload.shm_size:
                create_options["shm_size"] = workload.shm_size

            pid_mode = _pid_namespace(
                workload,
                pause_container_namespace,
                uses_ascend_a5,
            )
            if pid_mode:
                create_options["pid_mode"] = pid_mode

            # Parameterize restart policy.
            match c.restart_policy:
                case ContainerRestartPolicyEnum.ON_FAILURE:
                    create_options["restart_policy"] = {
                        "Name": "on-failure",
                    }
                case ContainerRestartPolicyEnum.ALWAYS:
                    create_options["restart_policy"] = {
                        "Name": "always",
                    }

            # Parameterize execution.
            if c.execution:
                create_options["working_dir"] = c.execution.working_dir
                create_options["entrypoint"] = c.execution.command
                create_options["command"] = c.execution.args
                run_as_user = (
                    c.execution.run_as_user
                    if c.execution.run_as_user is not None
                    else workload.run_as_user
                )
                run_as_group = (
                    c.execution.run_as_group
                    if c.execution.run_as_group is not None
                    else workload.run_as_group
                )
                if run_as_user is not None:
                    create_options["user"] = run_as_user
                    if run_as_group is not None:
                        create_options["user"] = f"{run_as_user}:{run_as_group}"
                if run_as_group is not None:
                    create_options["group_add"] = [run_as_group]
                    if workload.fs_group is not None:
                        create_options["group_add"] = [run_as_group, workload.fs_group]
                elif workload.fs_group is not None:
                    create_options["group_add"] = [workload.fs_group]
                create_options["sysctls"] = (
                    {sysctl.name: sysctl.value for sysctl in workload.sysctls or []}
                    if workload.sysctls
                    else None
                )
                create_options["read_only"] = c.execution.readonly_rootfs
                create_options["privileged"] = c.execution.privileged
                if cap := c.execution.capabilities:
                    create_options["cap_add"] = (
                        list(cap.add) if cap.add is not None else None
                    )
                    create_options["cap_drop"] = (
                        list(cap.drop) if cap.drop is not None else None
                    )

            # Parameterize environment variables.
            create_options["environment"] = {
                e.name: e.value
                for e in c.envs or []
                if not e.name.startswith("GPUSTACK_RUNTIME_DEPLOY_")
            }

            # Parameterize resources.
            needs_ascend_driver_mount = False
            needs_ascend_a5_mounts = False
            hccl_topo_file_path: str | None = None
            requested_runtime_envs: set[str] = set()
            if c.resources:
                cdi = (
                    envs.GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY.lower()
                    == "cdi"
                )
                fmt = "plain" if not cdi else "cdi"

                for r_k, r_v in c.resources.items():
                    if r_k == "cpu":
                        if isinstance(r_v, int | float):
                            create_options["cpu_shares"] = ceil(r_v * 1024)
                        elif isinstance(r_v, str) and r_v.isdigit():
                            create_options["cpu_shares"] = ceil(float(r_v) * 1024)
                        continue
                    if r_k == "memory":
                        if isinstance(r_v, int):
                            create_options["mem_limit"] = r_v
                            create_options["mem_reservation"] = r_v
                            create_options["memswap_limit"] = r_v
                        elif isinstance(r_v, str):
                            v = r_v.lower().removesuffix("i")
                            create_options["mem_limit"] = v
                            create_options["mem_reservation"] = v
                            create_options["memswap_limit"] = v
                        continue

                    runtime_envs = _resolve_resource_runtime_envs(self, r_k)
                    if runtime_envs is None:
                        continue

                    privileged = create_options.get("privileged", False)
                    resource_values = parse_resource_values(r_v)
                    if not resource_values:
                        continue
                    requested_runtime_envs.update(runtime_envs)
                    _set_resource_runtimes(
                        create_options,
                        sorted(requested_runtime_envs),
                    )
                    all_requested = resource_values == ["all"]

                    # Generate CDI config if not yet.
                    if cdi and envs.GPUSTACK_RUNTIME_DOCKER_CDI_SPECS_GENERATE:
                        for ren in runtime_envs:
                            manu = self.get_manufacturer(ren)
                            cdi_config, cdi_config_path = cdi_dump_config(
                                manufacturer=manu,
                                output=envs.GPUSTACK_RUNTIME_DEPLOY_CDI_SPECS_DIRECTORY,
                            )
                            if cdi_config and cdi_config_path:
                                if logger.isEnabledFor(logging.DEBUG):
                                    logger.debug(
                                        "Generated CDI configuration for '%s' at '%s':\n%s",
                                        manu,
                                        cdi_config_path,
                                        cdi_config,
                                    )
                                else:
                                    logger.info(
                                        "Generated CDI configuration for '%s' at '%s'",
                                        manu,
                                        cdi_config_path,
                                    )
                            elif cdi_config:
                                logger.info(
                                    "Reuse generated CDI configuration for '%s'",
                                    manu,
                                )
                            else:
                                logger.warning(
                                    "Delegated CDI configuration by other tools for '%s', "
                                    "e.g. for NVIDIA devices, please follow NVIDIA Container Toolkit Manual CDI Specification Generation to generate the CDI configuration, "
                                    "see https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/cdi-support.html#manual-cdi-specification-generation",
                                    manu,
                                )

                    if all_requested:
                        create_options["privileged"] = True

                    for ren in runtime_envs:
                        if (
                            not cdi
                            and not (all_requested or privileged)
                            and self.get_manufacturer(ren) == ManufacturerEnum.INTEL
                        ):
                            # Nothing reads the visible devices variable of Intel,
                            # as there is no container runtime for it: the
                            # container would start without any device.
                            msg = (
                                f"Cannot create container {container_name}: "
                                "Intel devices can only be injected into a "
                                "non-privileged container through CDI; set "
                                "GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY=CDI, "
                                "or run the container privileged "
                                f"(requested {r_k}={r_v})"
                            )
                            raise OperationError(msg)
                        if all_requested or privileged:
                            r_vs = self.get_runtime_visible_devices(ren, fmt)
                        else:
                            r_vs = self.map_runtime_visible_devices(
                                ren,
                                resource_values,
                                fmt,
                            )
                        if not r_vs or (
                            ren == UNKNOWN_RUNTIME_ENV and not all_requested
                        ):
                            msg = (
                                f"Cannot create container {container_name}: "
                                f"no detected devices for {ren} "
                                f"(requested {r_k}={r_v})"
                            )
                            raise OperationError(msg)
                        if cdi:
                            create_options.setdefault("device_requests", []).append(
                                docker.types.DeviceRequest(
                                    driver="cdi",
                                    count=0,
                                    device_ids=r_vs,
                                ),
                            )
                        else:
                            create_options["environment"][ren] = ",".join(r_vs)

                        driver_hint, a5_hint, topo_hint = self._collect_ascend_hints(
                            ren,
                            resource_values,
                            all_devices=(all_requested or privileged),
                            cdi=cdi,
                        )
                        needs_ascend_driver_mount = (
                            needs_ascend_driver_mount or driver_hint
                        )
                        needs_ascend_a5_mounts = needs_ascend_a5_mounts or a5_hint
                        hccl_topo_file_path = hccl_topo_file_path or topo_hint

                    # If not requesting all devices but privileged,
                    # must configure visible devices.
                    if not all_requested and privileged:
                        b_vs = self.map_backend_visible_devices(
                            runtime_envs,
                            resource_values,
                        )
                        create_options["environment"].update(b_vs)

                    # Pin the device ordering whenever the container ends up
                    # seeing more than one device, so its numbering stays
                    # aligned with the detection. Requesting all devices is
                    # measured rather than special-cased: a single-device host
                    # has nothing to reorder. A privileged container sees every
                    # device of the host whatever it requested.
                    if (
                        privileged
                        or self.count_requested_devices(runtime_envs, resource_values)
                        > 1
                    ):
                        o_vs = self.map_visible_devices_ordering(runtime_envs)
                        # Take the ordering as default,
                        # never overwrite the one declared by the container.
                        create_options["environment"] = {
                            **o_vs,
                            **create_options["environment"],
                        }

                    # Configure affinity if applicable.
                    create_options.update(
                        self.map_visible_devices_affinities(
                            runtime_envs,
                            resource_values,
                        ),
                    )

            # Parameterize RDMA options.
            self._append_rdma_options(create_options, c)

            # Parameterize mounts.
            self._append_container_mounts(
                create_options,
                c,
                ephemeral_volume_name_mapping,
            )
            self._append_accelerator_injection(create_options, c)

            if envs.GPUSTACK_RUNTIME_DOCKER_MUTE_ORIGINAL_HEALTHCHECK:
                create_options["healthcheck"] = {
                    "test": [
                        "NONE",
                    ],
                }

            # Parameterize health checks.
            # Since Docker only support one complete check,
            # we always pick the first check as target.
            if c.profile == ContainerProfileEnum.RUN and c.checks:
                # If the first check is teardown-enabled,
                # enable auto-heal for the container.
                if c.checks[0].teardown:
                    create_options["labels"][
                        f"{_LABEL_COMPONENT_HEAL_PREFIX}-{workload.name}"
                    ] = "true"

                create_options["healthcheck"] = self._parameterize_healthcheck(
                    c.checks[0],
                )

            # Finalize options and compare against any existing container.
            if c.profile == ContainerProfileEnum.RUN:
                create_options = self._mutate_create_options(create_options)
            if needs_ascend_driver_mount or needs_ascend_a5_mounts:
                self._append_ascend_host_mounts(
                    create_options,
                    c,
                    include_driver=needs_ascend_driver_mount,
                    include_a5_conditional=needs_ascend_a5_mounts,
                )
            if hccl_topo_file_path:
                inject_default_env_var(
                    create_options,
                    HCCL_TOPO_FILE_PATH_ENV,
                    hccl_topo_file_path,
                )

            spec_hash = compute_container_spec_hash(
                image=c.image,
                create_options=create_options,
                detach=detach,
                files=c.files,
                image_pull_policy=c.image_pull_policy,
                ignored_label=_LABEL_SPEC_HASH,
            )
            create_options["labels"][_LABEL_SPEC_HASH] = spec_hash

            if (
                d_container := self._reuse_or_remove_container(
                    workload.name,
                    container_name,
                    spec_hash,
                )
            ) is not None:
                if c.profile == ContainerProfileEnum.INIT:
                    d_init_containers.append(d_container)
                else:
                    d_run_containers.append(d_container)
                continue

            # Create the container.
            try:
                if envs.GPUSTACK_RUNTIME_DEPLOY_PRINT_CONVERSION:
                    clogger.info(
                        f"Creating container %s with options:{os.linesep}%s",
                        container_name,
                        safe_json(create_options, indent=2),
                    )

                d_container = self._client.containers.create(
                    image=self._get_image(c.image, c.image_pull_policy, c.envs),
                    detach=detach,
                    **create_options,
                )

                # Upload ephemeral files into the container.
                self._upload_ephemeral_files(c, d_container)

            except docker.errors.APIError as e:
                msg = f"Failed to create container {container_name}{_detail_api_call_error(e)}"
                raise OperationError(msg) from e
            else:
                if c.profile == ContainerProfileEnum.INIT:
                    d_init_containers.append(d_container)
                else:
                    d_run_containers.append(d_container)

        return d_init_containers, d_run_containers

    @staticmethod
    def _start_containers(
        container: docker.models.containers.Container
        | list[docker.models.containers.Container],
        force: bool = True,
    ):
        """
        Start or restart the container(s) based on their current status.

        Args:
            container:
                A Docker container or a list of Docker containers to start or restart.
            force:
                To force restart or unpause the container if it's in exited or paused status.

        Raises:
            docker.errors.APIError:
                If the container fails to start or restart.

        """
        if isinstance(container, list):
            for c in container:
                DockerDeployer._start_containers(c)
            return

        match container.status:
            case "created":
                container.start()
            case "exited" | "dead":
                if force:
                    container.restart()
            case "paused":
                if force:
                    container.unpause()

    def __init__(self):
        super().__init__(_NAME)
        self._client = self._get_client()

    def _prepare_mirrored_deployment(self):
        """
        Prepare for mirrored deployment.

        """
        # Prepare mirrored deployment if enabled.
        if self._mutate_create_options:
            return
        self._mutate_create_options = lambda o: o

        # Retrieve self-container info.
        try:
            self_container = self._find_self_container()
            if not self_container:
                return
            logger.info(
                "Mirrored deployment enabled, using self Container %s for options mirroring",
                self_container.short_id,
            )
            self_image = self_container.image
        except docker.errors.APIError:
            logger.exception(
                "Mirrored deployment enabled, but failed to get self Container, skipping",
            )
            return

        # Process mirrored deployment options.
        ## - Container runtime
        mirrored_runtime: str = self_container.attrs["HostConfig"].get("Runtime", "")
        ## - Container customized envs
        self_container_envs: dict[str, str] = dict(
            item.split("=", 1) for item in self_container.attrs["Config"].get("Env", [])
        )
        self_image_envs: dict[str, str] = (
            dict(
                item.split("=", 1) for item in self_image.attrs["Config"].get("Env", [])
            )
            if self_image.attrs["Config"]
            else {}
        )
        mirrored_envs: dict[str, str] = {
            # Filter out gpustack-internal envs and same-as-image envs.
            k: v
            for k, v in self_container_envs.items()
            if (
                not k.startswith("GPUSTACK_")
                and (k not in self_image_envs or v != self_image_envs[k])
            )
        }
        if igs := envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_ENVIRONMENTS:
            mirrored_envs = {
                # Filter out ignored envs.
                k: v
                for k, v in mirrored_envs.items()
                if k not in igs
            }
        ## - Container customized mounts
        mirrored_mounts: list[dict[str, Any]] = [
            # Always filter out Docker Socket and host-root mounts.
            m
            for m in (self_container.attrs["Mounts"] or [])
            if not (m.get("Destination") or "").endswith("/docker.sock")
            and not is_host_root_mount_path(m.get("Destination"))
        ]
        if igs := envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_VOLUMES:
            mirrored_mounts = [
                # Filter out ignored volume mounts.
                m
                for m in mirrored_mounts
                if m.get("Destination") not in igs
            ]
        ## - Container customized devices
        mirrored_devices: list[dict[str, Any]] = (
            self_container.attrs["HostConfig"].get("Devices") or []
        )
        if igs := envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_VOLUMES:
            mirrored_devices = [
                # Filter out ignored device mounts.
                d
                for d in mirrored_devices
                if d.get("PathInContainer") not in igs
            ]
        ## - Container customized device requests
        mirrored_device_requests: list[dict[str, Any]] = (
            self_container.attrs["HostConfig"].get("DeviceRequests") or []
        )
        ## - Container capabilities
        mirrored_capabilities: dict[str, list[str]] = {}
        if cap := self_container.attrs["HostConfig"].get("CapAdd"):
            mirrored_capabilities["add"] = cap
        if cap := self_container.attrs["HostConfig"].get("CapDrop"):
            mirrored_capabilities["drop"] = cap
        ## - Container group_adds
        mirrored_group_adds: list[str] = (
            self_container.attrs["HostConfig"].get("GroupAdd") or []
        )

        # Construct mutation function.
        def mutate_create_options(create_options: dict[str, Any]) -> dict[str, Any]:
            if create_options.get("name", "").endswith("-pause"):
                return create_options

            if mirrored_runtime and "runtime" not in create_options:
                create_options["runtime"] = mirrored_runtime

            if mirrored_envs:
                c_envs: dict[str, str] = create_options.get("environment", {})
                for k, v in mirrored_envs.items():
                    if k not in c_envs:
                        c_envs[k] = v
                create_options["environment"] = c_envs

            if mirrored_mounts:
                c_mounts: list[dict[str, Any]] = create_options.get("mounts") or []
                c_mounts_paths = {
                    normalize_mount_path(m.get("Target")) for m in c_mounts
                }
                for m in mirrored_mounts:
                    norm_dest = normalize_mount_path(m.get("Destination"))
                    if norm_dest in c_mounts_paths:
                        continue
                    type_ = m.get("Type", "volume")
                    source = m.get("Source")
                    if type_ == "volume":
                        source = m.get("Name")
                    target = m.get("Destination")
                    read_only = (
                        m.get("Mode", "") in ("ro", "readonly")
                        or m.get("RW", True) is False
                    )
                    propagation = (
                        m.get("Propagation") if m.get("Propagation", "") else None
                    )
                    c_mounts.append(
                        docker.types.Mount(
                            type=type_,
                            source=source,
                            target=target,
                            read_only=read_only,
                            propagation=propagation,
                        ),
                    )
                    c_mounts_paths.add(norm_dest)
                create_options["mounts"] = c_mounts

            if mirrored_devices:
                c_devices: list[dict[str, Any]] = []
                for c_device in create_options.get("devices") or []:
                    sp = c_device.split(":")
                    c_devices.append(
                        {
                            "PathOnHost": sp[0],
                            "PathInContainer": (
                                sp[1] if len(sp) > 1 and sp[1] else sp[0]
                            ),
                            "CgroupPermissions": (
                                sp[2] if len(sp) > 2 and sp[2] else "rwm"
                            ),
                        },
                    )
                c_devices_paths = {
                    normalize_mount_path(d.get("PathInContainer") or d["PathOnHost"])
                    for d in c_devices
                }
                for d in mirrored_devices:
                    path_on_host = d.get("PathOnHost")
                    if not path_on_host:
                        continue
                    path_in_container = d.get("PathInContainer") or path_on_host
                    norm_target = normalize_mount_path(path_in_container)
                    if norm_target in c_devices_paths:
                        continue
                    c_devices.append(
                        {
                            "PathOnHost": path_on_host,
                            "PathInContainer": path_in_container,
                            "CgroupPermissions": d.get("CgroupPermissions") or "rwm",
                        },
                    )
                    c_devices_paths.add(norm_target)
                create_options["devices"] = [
                    f"{d['PathOnHost']}:{d['PathInContainer']}:{d['CgroupPermissions']}"
                    for d in c_devices
                ]

            if mirrored_device_requests:
                c_device_requests: list[dict[str, Any]] = (
                    create_options.get("device_requests") or []
                )
                c_device_requests_ids = {
                    f"{r.get('Driver')}:{did}"
                    for r in c_device_requests
                    for did in r.get("DeviceIDs") or []
                }
                for r in mirrored_device_requests:
                    dri = r.get("Driver")
                    count = r.get("Count")
                    caps = r.get("Capabilities")
                    opts = r.get("Options")
                    orig_ids = r.get("DeviceIDs") or []

                    if count == -1:
                        final_ids = []
                    else:
                        final_ids = [
                            did
                            for did in orig_ids
                            if f"{dri}:{did}" not in c_device_requests_ids
                        ]
                        if not final_ids:
                            continue

                    c_device_requests.append(
                        docker.types.DeviceRequest(
                            driver=dri,
                            count=count,
                            device_ids=final_ids,
                            capabilities=caps,
                            options=opts,
                        ),
                    )
                create_options["device_requests"] = c_device_requests

            if mirrored_capabilities:
                caller_cap_drop = {
                    c_cap.upper().removeprefix("CAP_")
                    for c_cap in (create_options.get("cap_drop") or [])
                }
                caller_cap_add = {
                    c_cap.upper().removeprefix("CAP_")
                    for c_cap in (create_options.get("cap_add") or [])
                }
                if "add" in mirrored_capabilities and "ALL" not in caller_cap_drop:
                    c_cap_add: list[str] = list(create_options.get("cap_add") or [])
                    existing_add = set(caller_cap_add)
                    for c_cap in mirrored_capabilities["add"]:
                        norm_cap = c_cap.upper().removeprefix("CAP_")
                        if norm_cap in caller_cap_drop or norm_cap in existing_add:
                            continue
                        c_cap_add.append(c_cap)
                        existing_add.add(norm_cap)
                    create_options["cap_add"] = c_cap_add
                if "drop" in mirrored_capabilities and "ALL" not in caller_cap_add:
                    c_cap_drop: list[str] = list(create_options.get("cap_drop") or [])
                    existing_drop = set(caller_cap_drop)
                    for c_cap in mirrored_capabilities["drop"]:
                        norm_cap = c_cap.upper().removeprefix("CAP_")
                        if norm_cap in caller_cap_add or norm_cap in existing_drop:
                            continue
                        c_cap_drop.append(c_cap)
                        existing_drop.add(norm_cap)
                    create_options["cap_drop"] = c_cap_drop

            if mirrored_group_adds:
                c_group_adds: list[str] = list(create_options.get("group_add") or [])
                for c_ga in mirrored_group_adds:
                    if c_ga not in c_group_adds:
                        c_group_adds.append(c_ga)
                create_options["group_add"] = c_group_adds

            return create_options

        self._mutate_create_options = mutate_create_options

    def _find_self_container(self) -> docker.models.containers.Container | None:
        """
        Find the current container if running inside a Docker container.

        Returns:
            The Docker container if found, None otherwise.

        Raises:
            If failed to find itself.

        """
        if not envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT:
            logger.debug("Mirrored deployment disabled")
            return None

        # Get container ID or hostname.
        self_container_id = envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME
        if not self_container_id:
            self_container_id = socket.gethostname()
            debug_log_warning(
                logger,
                "Mirrored deployment enabled, but no Container name set, using hostname(%s) instead",
                self_container_id,
            )

        if envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME:
            # Directly get container.
            self_container = self._client.containers.get(self_container_id)
        else:
            # Find containers that matches the hostname.
            containers: list[docker.models.containers.Container] = []
            for c in self._client.containers.list():
                # Ignore workload containers with host network enabled.
                if _LABEL_WORKLOAD in c.labels:
                    continue
                # Ignore containers that do not match the hostname.
                if c.attrs["Config"].get("Hostname", "") != self_container_id:
                    continue
                # Ignore containers that do not match the filter labels.
                if envs.GPUSTACK_RUNTIME_DOCKER_MIRRORED_NAME_FILTER_LABELS and any(
                    c.labels.get(k) != v
                    for k, v in envs.GPUSTACK_RUNTIME_DOCKER_MIRRORED_NAME_FILTER_LABELS.items()
                ):
                    continue
                containers.append(c)

            # Validate found containers.
            if len(containers) != 1:
                msg = (
                    f"Found multiple Containers with the same hostname {self_container_id}, "
                    if len(containers) > 1
                    else f"Not found Container with hostname {self_container_id}, "
                    "please use `--env GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME=...` to specify the exact Container name"
                )
                raise docker.errors.NotFound(msg)

            self_container = containers[0]

        return self_container

    @_supported
    def _create(self, workload: WorkloadPlan):
        """
        Deploy a Docker workload.

        Args:
            workload:
                The workload to deploy.

        Raises:
            TypeError:
                If the Docker workload type is invalid.
            ValueError:
                If the Docker workload fails to validate.
            UnsupportedError:
                If Docker is not supported in the current environment.
            OperationError:
                If the Docker workload fails to deploy.

        """
        if not isinstance(workload, DockerWorkloadPlan | WorkloadPlan):
            msg = f"Invalid workload type: {type(workload)}"
            raise TypeError(msg)

        self._prepare_mirrored_deployment()
        # ascend-docker-runtime mounts the host ranktable itself in Env mode,
        # so this can only report, not prevent. CDI filters ranktable versions
        # directly, so skip the Env-only warning under CDI.
        if (
            envs.GPUSTACK_RUNTIME_DOCKER_RESOURCE_INJECTION_POLICY or ""
        ).lower() != "cdi":
            warn_incompatible_ascend_ranktable()

        if isinstance(workload, WorkloadPlan):
            workload = DockerWorkloadPlan(**workload.__dict__)
        workload.validate_and_default()
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("Creating workload:\n%s", workload.to_yaml())

        # Create ephemeral volumes if needed,
        # <configured volume name>: <actual volume name>
        ephemeral_volume_name_mapping: dict[str, str] = self._create_ephemeral_volumes(
            workload,
        )

        # Create pause container.
        pause_container = self._create_pause_container(workload)

        # Create init/run containers.
        init_containers, run_containers = self._create_containers(
            workload,
            ephemeral_volume_name_mapping,
            pause_container,
        )

        # Remove any stale init/run containers no longer declared in the plan
        # before creating/restoring the unhealthy restart sidecar.
        desired_names = {
            self._container_name(workload.name, c.profile, ci)
            for ci, c in enumerate(workload.containers)
        }
        self._remove_stale_containers(workload.name, desired_names)

        # Create unhealthy restart container if needed.
        unhealthy_restart_container = self._create_unhealthy_restart_container(workload)

        # Start containers in order: pause -> init(s) -> run(s) -> unhealthy restart
        try:
            self._start_containers(pause_container)
            self._start_containers(init_containers, force=False)
            self._start_containers(run_containers)
            if unhealthy_restart_container:
                self._start_containers(unhealthy_restart_container)
        except docker.errors.APIError as e:
            msg = (
                f"Failed to create workload {workload.name}{_detail_api_call_error(e)}"
            )
            raise OperationError(msg) from e

    @_supported
    def _get(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
    ) -> WorkloadStatus | None:
        """
        Get the status of a Docker workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.

        Returns:
            The status if found, None otherwise.

        Raises:
            UnsupportedError:
                If Docker is not supported in the current environment.
            OperationError:
                If the Docker workload fails to get.

        """
        list_options = {
            "filters": {
                "label": [
                    f"{_LABEL_WORKLOAD}={name}",
                    _LABEL_COMPONENT,
                ],
            },
        }

        try:
            d_containers = self._client.containers.list(
                all=True,
                **list_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to list containers for workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        if not d_containers:
            return None

        return DockerWorkloadStatus(
            name=name,
            d_containers=d_containers,
        )

    @_supported
    def _delete(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        grace_period_seconds: int | None = None,
    ) -> WorkloadStatus | None:
        """
        Delete a Docker workload.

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
                If Docker is not supported in the current environment.
            OperationError:
                If the Docker workload fails to delete.

        """
        # Check if the workload exists.
        workload = self.get(name=name, namespace=namespace)
        if not workload:
            return None

        # Remove all containers with the workload label.
        try:
            d_containers = getattr(workload, "_d_containers", [])
            DockerDeployer._teardown_containers(d_containers, grace_period_seconds)
        # NB(thxCode): Deleting a workload always fails with an OperationError,
        # as neither the Docker SDK errors nor the transport ones underneath them
        # share a base class narrow enough to catch on its own.
        except Exception as e:
            msg = f"Failed to delete containers for workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        # Remove all ephemeral volumes with the workload label.
        try:
            list_options = {
                "filters": {
                    "label": [
                        f"{_LABEL_WORKLOAD}={name}",
                    ],
                },
            }
            d_volumes = self._client.volumes.list(
                **list_options,
            )

            for v in d_volumes:
                v.remove(
                    force=True,
                )
        except Exception as e:
            msg = f"Failed to delete volumes for workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return workload

    @_supported
    def _list(
        self,
        namespace: WorkloadNamespace | None = None,
        labels: dict[str, str] | None = None,
    ) -> list[WorkloadStatus]:
        """
        List all Docker workloads.

        Args:
            namespace:
                The namespace of the workloads.
            labels:
                Labels to filter workloads.

        Returns:
            A list of workload statuses.

        Raises:
            UnsupportedError:
                If Docker is not supported in the current environment.
            OperationError:
                If the Docker workloads fail to list.

        """
        list_options = {
            "filters": {
                "label": [
                    *[
                        f"{k}={v}"
                        for k, v in (labels or {}).items()
                        if k
                        not in (
                            _LABEL_WORKLOAD,
                            _LABEL_COMPONENT,
                            _LABEL_COMPONENT_INDEX,
                        )
                    ],
                    _LABEL_WORKLOAD,
                    _LABEL_COMPONENT,
                ],
            },
        }

        try:
            d_containers = self._client.containers.list(
                all=True,
                **list_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to list workloads' containers{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        # Group containers by workload name,
        # <workload name>: [docker.models.containers.Container, ...]
        workload_mapping: dict[str, list[docker.models.containers.Container]] = {}
        for c in d_containers:
            n = c.labels.get(_LABEL_WORKLOAD, None)
            if not n:
                continue
            if n not in workload_mapping:
                workload_mapping[n] = []
            workload_mapping[n].append(c)

        return [
            DockerWorkloadStatus(
                name=name,
                d_containers=d_containers,
            )
            for name, d_containers in workload_mapping.items()
        ]

    @_supported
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
        Get logs of a Docker workload or a specific container.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            token:
                The operation token representing a specific container ID.
                If None, fetch logs from the main RUN container of the workload.
            timestamps:
                Whether to include timestamps in the logs.
            tail:
                Number of lines from the end of the logs to show. If None, show all logs.
            since:
                Show logs since this time (in seconds since epoch). If None, show all logs.
            follow:
                Whether to stream the logs in real-time.

        Returns:
            The logs as a byte string, a string or a generator yielding byte strings or strings if follow is True.

        Raises:
            UnsupportedError:
                If Docker is not supported in the current environment.
            OperationError:
                If the Docker workload fails to fetch logs.

        """
        workload = self.get(name=name, namespace=namespace)
        if not workload:
            msg = f"Workload {name} not found"
            raise OperationError(msg)

        d_containers = getattr(workload, "_d_containers", [])
        container = next(
            (
                c
                for c in d_containers
                if (
                    c.id == token
                    if token
                    else c.labels.get(_LABEL_COMPONENT_INDEX) == "0"
                )
            ),
            None,
        )
        if not container:
            msg = f"Loggable container of workload {name} not found"
            if token:
                msg += f" with token {token}"
            raise OperationError(msg)

        logs_options = {
            "timestamps": timestamps,
            "tail": tail,
            "since": since,
            "follow": follow,
        }

        try:
            output = container.logs(
                stream=follow,
                **logs_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to fetch logs for container {container.name} of workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            return output

    @_supported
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
        Execute a command in a Docker workload or a specific container.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            token:
                The operation token representing a specific container ID.
                If None, execute in the main RUN container of the workload.
            detach:
                Whether to run the command in detached mode.
            command:
                The command to execute. If None, defaults to "/bin/sh".
            args:
                Additional arguments for the command.

        Returns:
            If detach is False, return a WorkloadExecStream.
            otherwise, return the output of the command as a byte string or string.

        Raises:
            UnsupportedError:
                If Docker is not supported in the current environment.
            OperationError:
                If the Docker workload fails to execute the command.

        """
        workload = self.get(name=name, namespace=namespace)
        if not workload:
            msg = f"Workload {name} not found"
            raise OperationError(msg)

        d_containers = getattr(workload, "_d_containers", [])
        container = next(
            (
                c
                for c in d_containers
                if (c.id == token if token else c.labels.get(_LABEL_COMPONENT) == "run")
            ),
            None,
        )
        if not container:
            msg = f"Executable container of workload {name} not found"
            if token:
                msg += f" with token {token}"
            raise OperationError(msg)

        attach = not detach or not command
        exec_options = {
            "stdout": True,
            "stderr": True,
            "stdin": attach,
            "socket": attach,
            "tty": attach,
            "cmd": [*command, *(args or [])] if command else ["/bin/sh"],
        }

        try:
            _, output = container.exec_run(
                detach=False,
                **exec_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to exec command in container {container.name} of workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            if not attach:
                return output
            return DockerWorkloadExecStream(output)

    @_supported
    def _inspect(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
    ) -> str | None:
        """
        Inspect a Docker workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.

        Returns:
            The inspection result as a JSON string. None if not found.

        Raises:
            UnsupportedError:
                If Docker is not supported in the current environment.
            OperationError:
                If the Docker workload fails to inspect.

        """
        workload = self._get(name=name, namespace=namespace)
        if not workload:
            return None

        d_containers = getattr(workload, "_d_containers", [])
        if not d_containers:
            return None

        result = []
        for c in d_containers:
            c_attrs = c.attrs
            # Mask sensitive environment variables
            if "Env" in c_attrs["Config"]:
                for i, env in enumerate(c_attrs["Config"]["Env"] or []):
                    env_name, _ = env.split("=", maxsplit=1)
                    if sensitive_env_var(env_name):
                        c_attrs["Config"]["Env"][i] = f"{env_name}=******"
            result.append(c_attrs)
        return safe_json(result, indent=2)

    def _find_self_container_for_endoscopy(self) -> docker.models.containers.Container:
        """
        Find the self container for endoscopy.
        Only works in mirrored deployment mode.

        Returns:
            The self container object.

        Raises:
            UnsupportedError:
                If endoscopy is not supported in the current environment.

        """
        try:
            self_container = self._find_self_container()
        except docker.errors.APIError as e:
            msg = "Endoscopy is not supported in the current environment: Mirrored deployment enabled, but failed to get self Container"
            raise UnsupportedError(msg) from e
        except Exception as e:
            msg = "Endoscopy is not supported in the current environment: Failed to get self Container"
            raise UnsupportedError(msg) from e

        if not self_container:
            msg = "Endoscopy is not supported in the current environment: Mirrored deployment disabled"
            raise UnsupportedError(msg)
        return self_container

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
                If endoscopy is not supported in the current environment.
            OperationError:
                If the deployer fails to get logs.

        """
        self_container = self._find_self_container_for_endoscopy()

        logs_options = {
            "timestamps": timestamps,
            "tail": tail if tail is not None and tail >= 0 else None,
            "since": since,
            "follow": follow,
        }

        try:
            output = self_container.logs(
                stream=follow,
                **logs_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to fetch logs for self Container {self_container.short_id}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            return output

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
                If endoscopy is not supported in the current environment.
            OperationError:
                If the deployer fails to execute the command.

        """
        self_container = self._find_self_container_for_endoscopy()

        attach = not detach or not command
        exec_options = {
            "stdout": True,
            "stderr": True,
            "stdin": attach,
            "socket": attach,
            "tty": attach,
            "cmd": [*command, *(args or [])] if command else ["/bin/sh"],
        }

        try:
            _, output = self_container.exec_run(
                detach=False,
                **exec_options,
            )
        except docker.errors.APIError as e:
            msg = f"Failed to exec command in self Container {self_container.short_id}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            if not attach:
                return output
            return DockerWorkloadExecStream(output)

    def _endoscopic_inspect(self) -> str:
        """
        Inspect the deployer itself.
        Only works in mirrored deployment mode.

        Returns:
            The inspection result.

        Raises:
            UnsupportedError:
                If endoscopy is not supported in the current environment.
            OperationError:
                If the deployer fails to execute the command.

        """
        self_container = self._find_self_container_for_endoscopy()

        c_attrs = self_container.attrs
        # Mask sensitive environment variables
        if "Env" in c_attrs["Config"]:
            for i, env in enumerate(c_attrs["Config"]["Env"] or []):
                env_name, _ = env.split("=", maxsplit=1)
                if sensitive_env_var(env_name):
                    c_attrs["Config"]["Env"][i] = f"{env_name}=******"

        return safe_json(c_attrs, indent=2)


def _has_restart_policy(
    container: docker.models.containers.Container,
) -> bool:
    return (
        container.attrs["HostConfig"].get("RestartPolicy", {}).get("Name", "no") != "no"
    )


def _stop_containers(
    containers: list[docker.models.containers.Container],
    grace_period_seconds: int,
):
    """
    Stop the given containers concurrently,
    so each of them gets the whole grace period,
    which mirrors how Kubernetes terminates the containers of a Pod.

    A container failing to stop is left to the forceful removal following this,
    as the removal is the authoritative teardown.

    Args:
        containers:
            List of Docker containers to stop.
        grace_period_seconds:
            Duration in seconds the containers need to terminate gracefully.

    """
    if not containers:
        return

    def stop(container: docker.models.containers.Container):
        try:
            container.stop(
                timeout=grace_period_seconds,
            )
        except Exception:
            debug_log_exception(logger, f"Failed to stop container {container.name}")

    with ThreadPoolExecutor(max_workers=min(len(containers), 16)) as pool:
        list(pool.map(stop, containers))


def _termination_grace_period_seconds(
    containers: list[docker.models.containers.Container],
    override: int | None = None,
) -> int:
    """
    Resolve how long the given containers may take to terminate gracefully,
    which prefers the given override, then the one declared by the workload plan,
    and finally the default.

    Args:
        containers:
            List of Docker containers in the workload.
        override:
            Duration in seconds overriding the one declared by the workload plan.

    Returns:
        The duration in seconds.

    """
    if override is not None:
        return override

    for c in containers:
        declared = c.labels.get(_LABEL_TERMINATION_GRACE_PERIOD_SECONDS)
        if declared:
            with contextlib.suppress(ValueError):
                return max(0, int(declared))

    return DEFAULT_TERMINATION_GRACE_PERIOD_SECONDS


class DockerWorkloadExecStream(WorkloadExecStream):
    """
    A WorkloadExecStream implementation for Docker exec socket streams.
    """

    _sock: socket.SocketIO | None = None

    def __init__(self, sock: socket.SocketIO):
        super().__init__()
        self._sock = sock

    @property
    def closed(self) -> bool:
        return not (self._sock and not self._sock.closed)

    def fileno(self) -> int:
        return self._sock.fileno()

    def read(self, size=-1) -> bytes | None:
        if self.closed:
            return None
        return self._sock.read(size)

    def write(self, data: bytes) -> int:
        if self.closed:
            return 0
        return self._sock.write(data)

    def close(self):
        if self.closed:
            return
        self._sock.close()


def _detail_api_call_error(err: Exception) -> str:
    """
    Explain a Docker API error in a concise way,
    if the envs.GPUSTACK_RUNTIME_DEPLOY_API_CALL_ERROR_DETAIL is enabled.

    Args:
        err:
            The Docker API error, or the transport error underneath it.

    Returns:
        A concise explanation of the error.

    """
    if not envs.GPUSTACK_RUNTIME_DEPLOY_API_CALL_ERROR_DETAIL:
        return ""

    if not isinstance(err, docker.errors.APIError):
        return f": {err}"

    msg = f": Docker {'Client' if err.is_client_error() else 'Server'} Error"
    if err.explanation:
        msg += f": {err.explanation}"
    elif err.response.reason:
        msg += f": {err.response.reason}"
    else:
        msg += f": status code {err.response.status_code}"

    return msg


def _print_pull_logs(logs, image, tag):
    """
    Display Docker image pull logs.

    Args:
        logs:
            The logs from Docker image pull.
        image:
            The image being pulled.
        tag:
            The image tag being pulled.

    """
    if (
        not envs.GPUSTACK_RUNTIME_DOCKER_IMAGE_NO_PULL_VISUALIZATION
        and sys.stderr.isatty()
    ):
        _visualize_pull_logs(logs, tag)
    else:
        _textualize_pull_logs(logs, image, tag)


def _visualize_pull_logs(logs, tag):
    """
    Display Docker image pull logs as progress bars.

    Args:
        logs:
            The logs from Docker image pull.
        tag:
            The image tag being pulled.

    """
    pbars: dict[str, tqdm] = {}
    dmsgs: list[str] = []

    try:
        for log in logs:
            id_ = log.get("id", None)
            status = log.get("status", "")
            if not id_:
                dmsgs.append(status)
                continue
            if id_ == tag:
                continue

            progress = log.get("progressDetail", {})
            progress_total = progress.get("total", None)
            progress_current = progress.get("current", None)

            if id_ not in pbars:
                pbars[id_] = tqdm(
                    unit="B",
                    unit_scale=True,
                    desc=f"{id_}: {status}",
                    bar_format="{desc}",
                )
                continue

            pbars[id_].desc = f"{id_}: {status}"
            if progress_total is not None:
                pbars[id_].total = progress_total
                bf = "{desc} |{bar}| {n_fmt}/{total_fmt} [{rate_fmt}{postfix}]"
                pbars[id_].bar_format = bf
            elif progress_current is not None:
                pbars[id_].bar_format = "{desc} {n_fmt} [{rate_fmt}{postfix}]"
            else:
                pbars[id_].bar_format = "{desc}"

            if progress_current:
                pbars[id_].n = progress_current

            pbars[id_].refresh()
    finally:
        for pbar in pbars.values():
            pbar.close()
        pbars.clear()

    for msg in dmsgs:
        print(msg, flush=True)


def _textualize_pull_logs(logs, image, tag):
    """
    Display Docker image pull logs as plain text.

    Args:
        logs:
            The logs from Docker image pull.
        image:
            The image being pulled.
        tag:
            The image tag being pulled.

    """
    pstats: dict[str, tuple[int, int, int]] = {}
    dmsgs: list[str] = []

    p_c: int = 0  # bytes cursor
    p_c_m: int = 1  # bytes cursor move
    p_c_p: int = 0  # progress cursor
    p_c_p_m: int = 1  # progress cursor move

    for log in logs:
        id_ = log.get("id", None)
        status = log.get("status", "")
        if not id_:
            dmsgs.append(status)
            continue
        if id_ == tag:
            continue

        if id_ not in pstats:
            pstats[id_] = (0, 0, 0)
            if status in ["Pull complete", "Already exists"]:
                pstats[id_] = (0, 0, 100)
            continue

        progress = log.get("progressDetail", {})
        progress_total = progress.get("total", None)
        progress_current = progress.get("current", None)

        if progress_total is not None or progress_current is not None:
            pstats[id_] = (
                progress_total or 0,
                progress_current or 0,
                0 if not progress_total else progress_current * 100 // progress_total,
            )

        pstats_total, pstats_current, pstats_progress = 0, 0, 0
        for t, c, p in pstats.values():
            pstats_total += t
            pstats_current += c
            pstats_progress += p

        p_c_d = pstats_current - p_c  # bytes cursor delta

        if pstats_total:
            p_c_p_d = pstats_progress // len(pstats) - p_c_p  # progress cursor delta
            # Update textual progress when:
            # 1. Progress is not complete yet, and
            # 2. Progress cursor delta >= progress cursor move, or
            # 3. Bytes cursor delta >= bytes cursor move.
            if p_c_p < 100 and (p_c_p_d >= p_c_p_m or p_c_d >= p_c_m):
                p_c += p_c_d
                p_c_m = min(200 * _MiB, p_c_m + 2 * _MiB)
                p_c_p_n = min(p_c_p + p_c_p_d, 100)  # progress cursor new
                # Update progress cursor if it has advanced.
                if p_c_p_n > p_c_p:
                    p_c_p = p_c_p_n
                    p_c_p_m = min(5, p_c_p_m + 1, 100 - p_c_p)
                    print(f"Pulling image {image}: {p_c_p}%", flush=True)
        elif pstats_current:  # noqa: SIM102
            # Update textual progress when bytes cursor delta >= bytes cursor move.
            if p_c_d >= p_c_m:
                p_c += p_c_d
                p_c_m = min(200 * _MiB, p_c_m + 2 * _MiB)
                p_c_h = bytes_to_human_readable(p_c)
                print(f"Pulling image {image}: {p_c_h}", flush=True)

    for msg in dmsgs:
        print(msg, flush=True)
