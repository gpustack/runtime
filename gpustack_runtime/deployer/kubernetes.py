from __future__ import annotations as __future_annotations__

import contextlib
import json
import logging
import math
import os
import re
import time
from copy import copy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum
from pathlib import Path
from threading import Lock
from typing import TYPE_CHECKING, Any, Literal

import kubernetes
import kubernetes.stream.ws_client
import urllib3.connection
from cachetools.func import ttl_cache
from dataclasses_json import dataclass_json
from gpustack_runner import parse_image

from .. import envs
from ..detector import ManufacturerEnum
from ..logging import debug_log_exception
from . import ContainerCheck, ContainerMountModeEnum, OperationError
from .__hostfs__ import is_host_root_mount_path, mount_paths_overlap
from .__types__ import (
    DEFAULT_TERMINATION_GRACE_PERIOD_SECONDS,
    Container,
    ContainerPort,
    ContainerProfileEnum,
    EndoscopicDeployer,
    UnsupportedError,
    WorkloadExecStream,
    WorkloadName,
    WorkloadNamespace,
    WorkloadOperationToken,
    WorkloadPlan,
    WorkloadStatus,
    WorkloadStatusExit,
    WorkloadStatusOperation,
    WorkloadStatusStateEnum,
    _resolve_host_pid,
)
from .__utils__ import (
    HCCL_TOPO_FILE_PATH_ENV,
    base64_encode,
    fnv1a_32_hex,
    fnv1a_64_hex,
    parse_resource_values,
    safe_yaml,
    sensitive_env_var,
    validate_rfc1123_domain_name,
)
from .cdi.ascend import (
    is_a5_arch_family as is_ascend_a5_arch_family,
)
from .cdi.ascend import (
    resolve_a5_conditional_mounts as resolve_ascend_a5_conditional_mounts,
)
from .cdi.ascend import resolve_ascend_driver_mount, workload_uses_ascend_a5
from .cdi.ascend import (
    warn_incompatible_ranktable as warn_incompatible_ascend_ranktable,
)
from .k8s.devicemanager import (
    KubernetesResourceInjectionPolicyEnum,
    get_resource_injection_policy,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Mapping

    from .__types__ import DevicesMaterial

logger = logging.getLogger(__name__)
clogger = logger.getChild("conversion")

_LABEL_WORKLOAD = f"{envs.GPUSTACK_RUNTIME_DEPLOY_LABEL_PREFIX}/workload"
_LABEL_COMPONENT = f"{envs.GPUSTACK_RUNTIME_DEPLOY_LABEL_PREFIX}/component"

_ANNOTATION_PREFERRED_DEVICE_INDEX = "device.gpustack.ai/accelerator.preferred-index"
_ANNOTATION_REQUIRED_DEVICE_INDEX = "device.gpustack.ai/accelerator.required-index"

_RDMA_RESOURCE_KEY = "device.gpustack.ai/rdma"
_RDMA_SHARED_RESOURCE_KEY = "device.gpustack.ai/rdma.shared"
_RDMA_SHARES_PER_DEVICE = 64
_UNPROBED = object()

_ASCEND_HOST_VOLUME_PREFIX = "ascend-host-"
_ASCEND_HOST_MOUNT_TYPES: dict[str, str] = {
    "/etc/hccl_rootinfo.json": "File",
    "/lib/route.conf": "File",
    "/etc/hixlep": "Directory",
    "/usr/local/Ascend/driver": "Directory",
}
"""
Kubernetes hostPath volume types for Ascend Env host mounts.
Uses File and Directory strictly (never FileOrCreate or DirectoryOrCreate)
so missing paths are never created on the host.
"""

_NO_ENV_RUNTIME_KDP_RESOURCES: dict[ManufacturerEnum, tuple[str, str]] = {
    ManufacturerEnum.BIREN: ("Biren", "birentech.com/gpu"),
    ManufacturerEnum.HYGON: ("Hygon", "hygon.com/dcu"),
    ManufacturerEnum.INTEL: ("Intel", "intel.com/gpu"),
    ManufacturerEnum.KUNLUNXIN: ("Kunlunxin", "kunlunxin.com/xpu"),
    ManufacturerEnum.METAX: ("MetaX", "metax-tech.com/gpu"),
    ManufacturerEnum.THEAD: ("T-Head", "alibabacloud.com/ppu"),
}
"""
Manufacturers that have no OCI container runtime injecting devices via
environment variables in Kubernetes Env mode, mapped to their display name
and KDP resource key for error messages.
"""


@dataclass
class _AscendEnvInjection:
    """
    Per-container Ascend Env injection requirements tracked during Pod
    construction and applied after mirrored deployment mutation.
    """

    needs_driver_mount: bool = False
    needs_a5_mounts: bool = False
    hccl_topo_file_path: str | None = None


@dataclass
class _KdpDeviceSelection:
    """
    Pod-level KDP accelerator selection accumulated across containers before
    emitting placement annotations.
    """

    selected_devices: list[str] = field(default_factory=list)
    all_requested: bool = False


_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"

_IMAGE_PULL_BLOCKED_REASONS = frozenset(
    {
        "ErrImageNeverPull",
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
        "RegistryUnavailable",
    },
)
"""
Container waiting reasons meaning the image can never be pulled as requested,
so the workload has failed instead of merely waiting to start.
"""

_IMAGE_PULL_FAILED_EVENT_REASON = "Failed"
"""
The reason a kubelet stamps on the Event carrying the registry error, e.g.
"Failed to pull image ...: unauthorized". Any other warning the Pod collected,
a stale FailedScheduling among them, explains something else.
"""


class KubernetesWorkloadServiceTypeEnum(str, Enum):
    """
    Types for Kubernetes Service.
    """

    CLUSTER_IP = "ClusterIP"
    """
    ClusterIP: Exposes the service on a cluster-internal IP.
    """
    NODE_PORT = "NodePort"
    """
    NodePort: Exposes the service on each Node's IP at a static port.
    """
    LOAD_BALANCER = "LoadBalancer"
    """
    LoadBalancer: Exposes the service externally using a cloud provider's load balancer.
    """

    def __str__(self):
        return self.value


@dataclass_json
@dataclass
class KubernetesWorkloadPlan(WorkloadPlan):
    """
    Workload plan implementation for Kubernetes Deployment.

    Attributes:
        domain_suffix (str):
            Domain suffix for the cluster. Default is "cluster.local".
        service_type (KubernetesWorkloadServiceTypeEnum):
            Service type for the workload. Default is CLUSTER_IP.
        resource_injection_policy (KubernetesResourceInjectionPolicyEnum | None):
            Workload override for GPUSTACK_RUNTIME_KUBERNETES_RESOURCE_INJECTION_POLICY.
            None inherits the environment setting. Auto probes the target node.
        namespace (str | None):
            Namespace of the workload.
        name (str):
            Name of the workload,
            it should be unique in the deployer.
        labels (dict[str, str] | None):
            Labels to attach to the workload.
        annotations (dict[str, str] | None):
            Annotations to attach to the workload's Pod.
        host_network (bool):
            Indicates if the containers of the workload use the host network.
        host_ipc (bool):
            Indicates if the containers of the workload use the host IPC.
        host_pid (bool | None):
            Indicates if the containers of the workload use the host PID namespace.
            Unset derives from the workload's devices, e.g. workloads using
            Ascend A5 (Ascend 950) devices enable it.
            Namespaces enforcing the baseline or restricted Pod Security
            Standards reject Pods with it enabled.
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

    domain_suffix: str = envs.GPUSTACK_RUNTIME_KUBERNETES_DOMAIN_SUFFIX
    """
    Domain suffix for the cluster.
    """
    service_type: KubernetesWorkloadServiceTypeEnum = field(
        default_factory=lambda: envs.GPUSTACK_RUNTIME_KUBERNETES_SERVICE_TYPE,
    )
    """
    Service type for the workload.
    """

    resource_injection_policy: KubernetesResourceInjectionPolicyEnum | None = None
    """
    Device injection policy for this workload. None inherits
    GPUSTACK_RUNTIME_KUBERNETES_RESOURCE_INJECTION_POLICY (default Auto).
    Env uses runtime-visible device environment variables; KDP requests
    device-plugin resources; Auto detects the policy from the target node.
    This setting does not change the environment or other workloads.
    Env injection of all devices uses the runtime's privileged container path.
    """

    def validate_and_default(self):
        """
        Validate and set defaults for the workload plan.

        Raises:
            ValueError:
                If the workload plan is invalid.

        """
        if self.resource_injection_policy is not None:
            try:
                self.resource_injection_policy = KubernetesResourceInjectionPolicyEnum(
                    self.resource_injection_policy,
                )
            except ValueError as e:
                msg = f"Invalid resource injection policy '{self.resource_injection_policy}'"
                raise ValueError(msg) from e

        if self.labels is None:
            self.labels = {}
        if self.containers is None:
            self.containers = []

        self.labels[_LABEL_WORKLOAD] = self.name

        # Default and validate in the base class.
        super().validate_and_default()

        # Validate namespace
        if not self.namespace:
            self.namespace = envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE
        try:
            validate_rfc1123_domain_name(self.namespace)
        except ValueError as e:
            msg = f"Invalid namespace '{self.namespace}'"
            raise ValueError(msg) from e


@dataclass_json
@dataclass
class KubernetesWorkloadStatus(WorkloadStatus):
    """
    Workload status implementation for Kubernetes Deployment.
    """

    _k_pod: kubernetes.client.V1Pod | None = field(
        default=None,
        repr=False,
        metadata={
            "dataclasses_json": {
                "exclude": lambda _: True,
                "encoder": lambda _: None,
                "decoder": lambda _: None,
            },
        },
    )
    """
    Pod object from Kubernetes API,
    internal use only.
    """

    @staticmethod
    def parse_state(
        k_pod: kubernetes.client.V1Pod,
    ) -> WorkloadStatusStateEnum:
        """
        Parse the state of the workload from the Kubernetes Pod object.

        Args:
            k_pod:
                Pod object from Kubernetes API.

        Returns:
            The state of the workload.

        """
        match k_pod.status.phase:
            case "Pending":
                # A Pod blocked on an image it can never pull is not waiting for
                # anything: report it as failed so the caller stops watching a
                # workload that will never become ready.
                if KubernetesWorkloadStatus.parse_image_pull_block(k_pod):
                    return WorkloadStatusStateEnum.FAILED
                return WorkloadStatusStateEnum.PENDING
            case "Succeeded":
                return WorkloadStatusStateEnum.INACTIVE
            case "Failed":
                return WorkloadStatusStateEnum.FAILED
            case "Unknown":
                return WorkloadStatusStateEnum.UNKNOWN
            case "Running":
                if not k_pod.status.container_statuses:
                    return WorkloadStatusStateEnum.INITIALIZING
                for cs in k_pod.status.init_container_statuses or []:
                    if not cs.ready:
                        return WorkloadStatusStateEnum.INITIALIZING
                for cs in k_pod.status.container_statuses:
                    if not cs.ready:
                        return WorkloadStatusStateEnum.INITIALIZING

        return WorkloadStatusStateEnum.RUNNING

    @staticmethod
    def parse_image_pull_block(
        k_pod: kubernetes.client.V1Pod,
    ) -> kubernetes.client.V1ContainerStateWaiting | None:
        """
        Find the container state blocking the workload on an image pull.

        Args:
            k_pod:
                Pod object from Kubernetes API.

        Returns:
            The waiting state of the first container blocked on its image pull,
            None if no container is.

        """
        for cs in [
            *(k_pod.status.init_container_statuses or []),
            *(k_pod.status.container_statuses or []),
        ]:
            waiting = cs.state.waiting if cs.state else None
            if waiting and waiting.reason in _IMAGE_PULL_BLOCKED_REASONS:
                return waiting
        return None

    @staticmethod
    def _parse_exit(
        cs: kubernetes.client.V1ContainerStatus | None,
        name: str,
    ) -> WorkloadStatusExit | None:
        """
        Build the exit entry for a container that has terminated or is blocked
        from starting.

        Args:
            cs:
                Status of the container, None if the Pod reports none yet.
            name:
                Human-readable name of the container.

        Returns:
            A WorkloadStatusExit if the container has terminated or is blocked,
            None if it is running or has no state at all, and so contributes
            nothing.

        """
        if not cs or not cs.state:
            return None

        # Prefer the current termination, and fall back to the previous one, so
        # a container that has already restarted still reports why it died.
        terminated = cs.state.terminated or (
            cs.last_state.terminated if cs.last_state else None
        )
        if terminated:
            return WorkloadStatusExit(
                name=name,
                token=cs.name,
                exit_code=terminated.exit_code,
                reason=terminated.reason or "",
                message=terminated.message or "",
                started_at=(
                    terminated.started_at.strftime(_TIMESTAMP_FORMAT)
                    if terminated.started_at
                    else ""
                ),
                finished_at=(
                    terminated.finished_at.strftime(_TIMESTAMP_FORMAT)
                    if terminated.finished_at
                    else ""
                ),
                restart_count=cs.restart_count or 0,
            )

        if cs.state.waiting:
            # A container blocked from starting has never terminated,
            # so it carries a reason but no exit code.
            return WorkloadStatusExit(
                name=name,
                token=cs.name,
                reason=cs.state.waiting.reason or "",
                message=cs.state.waiting.message or "",
                restart_count=cs.restart_count or 0,
            )

        return None

    @staticmethod
    def _parse_pod_event_message(
        k_pod: kubernetes.client.V1Pod,
        core_api: kubernetes.client.CoreV1Api,
    ) -> str:
        """
        Read the Events of the given Pod and return the most relevant message.

        Args:
            k_pod:
                Pod object from Kubernetes API.
            core_api:
                Core API client to read the Events with.

        Returns:
            The message of the Pod's latest warning Event,
            empty if there is none or if the Events cannot be read.

        """
        field_selector = f"involvedObject.name={k_pod.metadata.name}"
        if k_pod.metadata.uid:
            # A recreated Pod takes the same name, so selecting by name alone
            # also selects its predecessor's Events.
            field_selector += f",involvedObject.uid={k_pod.metadata.uid}"

        try:
            k_events = core_api.list_namespaced_event(
                namespace=k_pod.metadata.namespace,
                field_selector=field_selector,
            )
        except kubernetes.client.exceptions.ApiException:
            # Any API failure degrades to no message rather than propagating:
            # this read only enriches a diagnosis the state and the reason
            # already carry. The expected one is a 403 on a cluster whose
            # manifest predates the Events rule, but a 500 or a timeout is no
            # reason to fail a status poll either.
            debug_log_exception(
                logger,
                "Failed to list events of pod %s/%s",
                k_pod.metadata.namespace,
                k_pod.metadata.name,
            )
            return ""

        # The warning Events carry the registry error, e.g. the "Failed" Event
        # behind a bare "ImagePullBackOff" reason.
        k_warnings = [
            k_event
            for k_event in k_events.items or []
            if k_event.type == "Warning" and k_event.message
        ]
        if not k_warnings:
            return ""

        # The API guarantees no ordering and an Event name carries a random
        # suffix, so list order is not time order: sort it. An Event carrying no
        # timestamp at all sorts first, i.e. loses to any that does.
        k_warnings.sort(
            key=lambda e: (
                (e.last_timestamp or e.event_time or e.first_timestamp)
                or datetime.min.replace(tzinfo=UTC)
            ),
        )

        # Among the warnings, the kubelet's image-pull failure is the one being
        # diagnosed, so it wins over a later warning about something else.
        return next(
            (
                k_event.message
                for k_event in reversed(k_warnings)
                if k_event.reason == _IMAGE_PULL_FAILED_EVENT_REASON
            ),
            k_warnings[-1].message,
        )

    def __init__(
        self,
        name: WorkloadName,
        k_pod: kubernetes.client.V1Pod,
        core_api: kubernetes.client.CoreV1Api | None = None,
        **kwargs,
    ):
        created_at = k_pod.metadata.creation_timestamp.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        labels = {
            k: v
            for k, v in (k_pod.metadata.labels or {}).items()
            if not k.startswith("runtime.gpustack.ai/")
        }
        annotations = {
            k: v
            for k, v in (k_pod.metadata.annotations or {}).items()
            if not k.startswith("runtime.gpustack.ai/")
        }

        super().__init__(
            name=name,
            created_at=created_at,
            namespace=k_pod.metadata.namespace,
            labels=labels,
            annotations=annotations,
            **kwargs,
        )

        self._k_pod = k_pod

        k_init_css = {cs.name: cs for cs in k_pod.status.init_container_statuses or []}
        k_css = {cs.name: cs for cs in k_pod.status.container_statuses or []}

        k_pod_annos = k_pod.metadata.annotations or {}
        for ci, c in enumerate(k_pod.spec.init_containers or []):
            cn = k_pod_annos.get(f"{_LABEL_COMPONENT}-init-{ci}-name", c.name)
            op = WorkloadStatusOperation(
                name=cn,
                token=c.name,
            )
            if c.restart_policy != "Never":
                self.executable.append(op)
            self.loggable.append(op)

            exit_ = self._parse_exit(k_init_css.get(c.name), cn)
            if exit_:
                self.exits.append(exit_)

        for ci, c in enumerate(k_pod.spec.containers):
            cn = k_pod_annos.get(f"{_LABEL_COMPONENT}-run-{ci}-name", c.name)
            op = WorkloadStatusOperation(
                name=cn,
                token=c.name,
            )
            self.executable.append(op)
            self.loggable.append(op)

            exit_ = self._parse_exit(k_css.get(c.name), cn)
            if exit_:
                self.exits.append(exit_)

        self.state = self.parse_state(k_pod)

        # Only a Pod failed on an image pull reads Events, which is both the
        # verdict's own condition and the traffic guard: any other Pod, running
        # or pending, costs no extra API call.
        image_pull_block = (
            self.parse_image_pull_block(k_pod)
            if self.state == WorkloadStatusStateEnum.FAILED
            and k_pod.status.phase == "Pending"
            else None
        )
        if image_pull_block:
            # The waiting reason alone ("ImagePullBackOff") omits the registry
            # error, which is the part explaining why the pull fails, so append
            # the Pod's Event message to it. This diagnosis is more specific
            # than the Pod's own status message, hence it wins.
            blocked_message = ": ".join(
                p for p in [image_pull_block.reason, image_pull_block.message] if p
            )
            event_message = (
                self._parse_pod_event_message(k_pod, core_api) if core_api else ""
            )
            self.state_message = (
                f"{blocked_message}; {event_message}"
                if event_message
                else blocked_message
            )
        elif k_pod.status.message:
            # Surface the Pod's status message, e.g. a device-plugin
            # admission rejection ("UnexpectedAdmissionError: Allocate
            # failed ...") on Failed Pods.
            self.state_message = k_pod.status.message


_NAME = "kubernetes"
"""
Name of the Kubernetes deployer.
"""


def _apply_instance_type_admission(
    pod: kubernetes.client.V1Pod,
    instance_type: str | None,
) -> None:
    """
    Stamp the Kueue queue-name label of the InstanceType's entrance
    LocalQueue onto the Pod, so the workload is admitted through the
    operator's queue for that InstanceType. The LocalQueue name is the
    FNV-1a 64 hash of the InstanceType name, mirroring the operator's
    FormatLocalQueueName ("gpustack-fnv64-<fnv64a-hex>").

    Skipped when no InstanceType is set, or when Kueue admission is
    disabled via GPUSTACK_RUNTIME_KUBERNETES_KDP_NO_KUEUE_ADMISSION —
    then the Pod is scheduled by the plain Kubernetes scheduler.
    """
    if not instance_type:
        return
    if envs.GPUSTACK_RUNTIME_KUBERNETES_KDP_NO_KUEUE_ADMISSION:
        return
    pod.metadata.labels["kueue.x-k8s.io/queue-name"] = (
        f"gpustack-fnv64-{fnv1a_64_hex(instance_type)}"
    )


def _pin_pod_for_kueue(
    pod: kubernetes.client.V1Pod,
    node_name: str | None,
) -> None:
    """
    Adjust node pinning for Kueue-gated Pods in place.

    Kueue-gated Pods (queue label present) cannot set spec.nodeName:
    the API forbids nodeName until all schedulingGates have been
    cleared. Pin via nodeSelector instead; kube-scheduler places
    the Pod on the same node once Kueue admits it.
    """
    if not node_name:
        return
    if "kueue.x-k8s.io/queue-name" not in (pod.metadata.labels or {}):
        return
    pod.spec.node_name = None
    pod.spec.node_selector = {
        **(pod.spec.node_selector or {}),
        "kubernetes.io/hostname": node_name,
    }


def _is_device_plugin_resource(resource_key: str) -> bool:
    """
    Report whether a resource key belongs to a device plugin resource family,
    which is either a CDI kind ("nvidia.com/gpu") or one of its suffixed
    variants ("nvidia.com/gpu.shared", "nvidia.com/gpu.sliced.units",
    "nvidia.com/gpu.partitioned.mig-1g.20gb").
    """
    return any(
        resource_key == cdi or resource_key.startswith(f"{cdi}.")
        for cdi in envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_CDI.values()
    )


def _match_runtime_class(resource_key: str) -> str:
    """
    Return the RuntimeClass name mapped to the device plugin resource family
    of the given resource key, which matches either a mapped base key
    ("huawei.com/npu") or one of its suffixed variants
    ("huawei.com/npu.sliced", "huawei.com/npu.sliced.units").
    Return an empty string if the key belongs to no mapped family.
    """
    for base_key, runtime_class_name in (
        envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_CLASS or {}
    ).items():
        if resource_key == base_key or resource_key.startswith(f"{base_key}."):
            return runtime_class_name
    return ""


def _upsert_env_var(
    env_list: list[kubernetes.client.V1EnvVar],
    name: str,
    value: str,
) -> None:
    """
    Update an existing V1EnvVar in place by name, or append a new one.

    Clears ``value_from`` on an existing entry so the updated plain value
    never collides with a prior ``valueFrom`` source or leaves duplicate entries.
    """
    for env_var in env_list:
        if env_var.name == name:
            env_var.value = value
            env_var.value_from = None
            return
    env_list.append(kubernetes.client.V1EnvVar(name=name, value=value))


def _resolve_runtime_class_name(
    pod: kubernetes.client.V1Pod,
    client: kubernetes.client.ApiClient,
    extra_resource_keys: Iterable[str] | None = None,
):
    """
    Resolve the RuntimeClass for the Pod from the device plugin resources
    requested by its containers (and any extra resource key hints), and set
    `pod.spec.runtime_class_name` when the mapped RuntimeClass object exists
    in the cluster.

    A Pod that already names a runtime class is left untouched, and the
    mirrored deployment fill stays the fallback for Pods without any
    mapped device request, so the precedence is:
    explicit > discovered > mirrored.
    """
    if pod.spec.runtime_class_name:
        return

    # Find the RuntimeClass mapped to the requested device resources,
    # keeping the first match on multi-vendor conflicts.
    runtime_class_name = ""
    for container in (pod.spec.containers or []) + (pod.spec.init_containers or []):
        resources = container.resources
        if not resources or not resources.requests:
            continue
        for r_k in resources.requests:
            matched = _match_runtime_class(r_k)
            if not matched:
                continue
            if runtime_class_name and runtime_class_name != matched:
                logger.warning(
                    "Container '%s' requests resource '%s' mapped to RuntimeClass '%s', "
                    "but keeping the first matched RuntimeClass '%s'",
                    container.name,
                    r_k,
                    matched,
                    runtime_class_name,
                )
                continue
            runtime_class_name = matched
    for r_k in extra_resource_keys or ():
        matched = _match_runtime_class(r_k)
        if not matched:
            continue
        if runtime_class_name and runtime_class_name != matched:
            logger.warning(
                "Workload requests resource '%s' mapped to RuntimeClass '%s', "
                "but keeping the first matched RuntimeClass '%s'",
                r_k,
                matched,
                runtime_class_name,
            )
            continue
        runtime_class_name = matched
    if not runtime_class_name:
        return

    # Set the RuntimeClass only if the object exists in the cluster,
    # as naming a missing class makes the kubelet reject the Pod.
    node_api = kubernetes.client.NodeV1Api(client)
    try:
        node_api.read_runtime_class(name=runtime_class_name)
    except kubernetes.client.exceptions.ApiException as e:
        if e.status == 403:
            logger.warning(
                "Workload requests device resources mapped to RuntimeClass '%s', "
                "but the deployer has no permission to read RuntimeClasses, "
                "leaving the Pod runtimeClassName empty",
                runtime_class_name,
            )
            return
        if e.status == 404:
            logger.warning(
                "Workload requests device resources mapped to RuntimeClass '%s', "
                "but that RuntimeClass is not available in the cluster, "
                "leaving the Pod runtimeClassName empty",
                runtime_class_name,
            )
            return
        raise

    logger.info(
        "Setting Pod runtimeClassName to '%s', "
        "resolved from the requested device resources",
        runtime_class_name,
    )
    pod.spec.runtime_class_name = runtime_class_name


def _set_privilege_escalation(container: kubernetes.client.V1Container) -> None:
    security = container.security_context or kubernetes.client.V1SecurityContext()
    capabilities = security.capabilities
    added_capabilities = (
        {
            capability.upper().removeprefix("CAP_")
            for capability in (capabilities.add or [])
        }
        if capabilities
        else set()
    )
    # Kubernetes cannot disable escalation for privileged containers, SYS_ADMIN, or ALL.
    security.allow_privilege_escalation = bool(
        security.privileged or added_capabilities.intersection({"SYS_ADMIN", "ALL"}),
    )
    container.security_context = security


def _resolve_privileged(container: Container, kdp: bool) -> bool:
    """
    Resolve whether a container runs privileged.

    Privilege is dropped when the container's devices are handed out by a
    device plugin, which is the case for every device plugin resource family
    and, under the KDP injection policy, for every mapped device request.

    A privileged container receives all device nodes of the host, so it
    enumerates -- and can use -- every accelerator on the node, no matter
    which one the device plugin allocated to it. That silently undoes
    slicing: a workload holding a single MIG device or a single memory slice
    still sees the untouched cards next to it, and a soft-slicing limit
    lands on whichever device comes first instead of the allocated one.

    Args:
        container:
            The container to resolve.
        kdp:
            Whether the KDP injection policy is in effect, resolved once per
            Pod so a workload's containers cannot disagree on it.

    """
    if not container.execution or not container.execution.privileged:
        return False
    if not container.resources:
        return True

    for r_k in container.resources:
        if r_k in ("cpu", "memory"):
            continue
        if _is_device_plugin_resource(r_k) or (
            kdp
            and (
                r_k
                in envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES
                or r_k == envs.GPUSTACK_RUNTIME_DEPLOY_AUTOMAP_RESOURCE_KEY
            )
        ):
            clogger.info(
                "Dropping privilege of container '%s', "
                "as its device request '%s' is allocated by a device plugin",
                container.name,
                r_k,
            )
            return False
    return True


def to_since_seconds(since: int | None) -> int | None:
    """
    Convert an absolute epoch into the relative duration the Kubernetes API takes.

    Every deployer reads `since` as an absolute epoch in seconds, but the
    Kubernetes client only exposes `sinceSeconds`, counted back from now.
    Rounding up and adding a second keeps the requested instant inside the
    window instead of just outside it; the caller sees a couple of seconds of
    older lines rather than a gap. The result is always positive, as the API
    ignores a zero or negative duration.

    Args:
        since:
            The absolute epoch in seconds, or None for no lower bound.

    Returns:
        The relative duration in seconds, or None if since is None.

    """
    if since is None:
        return None
    return max(1, math.ceil(time.time() - since) + 1)


class KubernetesDeployer(EndoscopicDeployer):
    """
    Deployer implementation for Kubernetes.
    """

    _client: kubernetes.client.ApiClient | None = None
    """
    Client for interacting with the Kubernetes API.
    """
    _node_name: str | None = None
    """
    Name of the node where the deployer is running.
    """
    _image_pull_secret: str | None = None
    """
    Image pull secret for pulling container images.
    """
    _mutate_create_pod: (
        Callable[[kubernetes.client.V1Pod], kubernetes.client.V1Pod] | None
    ) = None
    """
    Function to handle mirrored deployment, internal use only.
    """

    @staticmethod
    @ttl_cache(maxsize=1, ttl=60)
    def is_supported() -> bool:
        """
        Check if the deployer is supported in the current environment.

        Returns:
            True if the deployer is supported, False otherwise.

        """
        supported = False
        if envs.GPUSTACK_RUNTIME_DEPLOY.lower() not in ("auto", _NAME):
            return supported

        client = KubernetesDeployer._get_client()
        if client:
            try:
                version_api = kubernetes.client.VersionApi(client)
                version_info = version_api.get_code(_request_timeout=3)
                supported = version_info is not None
                if envs.GPUSTACK_RUNTIME_LOG_EXCEPTION:
                    logger.debug(
                        "Connected to Kubernetes API server: %s",
                        version_info,
                    )
            except kubernetes.client.exceptions.ApiException:
                debug_log_exception(
                    logger,
                    "Failed to connect to Kubernetes API server",
                )
            except urllib3.exceptions.MaxRetryError:
                pass

        return supported

    @staticmethod
    def _get_client(**kwargs) -> kubernetes.client.ApiClient | None:
        """
        Return a Kubernetes API client.

        Args:
            **kwargs:
                Additional arguments to pass to the Kubernetes config loader.

        Returns:
            A Kubernetes API client if the configuration is valid, None otherwise.

        """
        client = None

        try:
            with (
                Path(os.devnull).open("w") as dev_null,
                contextlib.redirect_stdout(dev_null),
                contextlib.redirect_stderr(dev_null),
            ):
                kubernetes.config.load_config(**kwargs)
                client = kubernetes.client.ApiClient()
                client.user_agent = "gpustack/runtime"
        except kubernetes.config.config_exception.ConfigException:
            debug_log_exception(logger, "Failed to get Kubernetes client")

        return client

    @staticmethod
    def _supported(func):
        """
        Decorator to check if Kubernetes is supported in the current environment.
        """

        def wrapper(self, *args, **kwargs):
            if not self.is_supported():
                msg = "Kubernetes is not supported in the current environment."
                raise UnsupportedError(msg)
            return func(self, *args, **kwargs)

        return wrapper

    def _create_ephemeral_configmaps(
        self,
        workload: KubernetesWorkloadPlan,
    ) -> dict[tuple[int, str], str]:
        """
        Create ephemeral files as ConfigMaps in Kubernetes.

        Returns:
            A mapping from (container index, configured path) to actual ConfigMap name.

        Raises:
            OperationError:
                If creating the ConfigMaps fails.

        """
        config_map_name_prefix = workload.name_rfc1123_guard

        ephemeral_filename_mapping: dict[tuple[int, str], str] = {}
        ephemeral_files: list[tuple[str, str]] = []
        for ci, c in enumerate(workload.containers):
            for fi, f in enumerate(c.files or []):
                if f.content is not None:
                    config_map_name = f"{config_map_name_prefix}-{ci}-{fi}"
                    ephemeral_filename_mapping[(ci, f.path)] = config_map_name
                    ephemeral_files.append((config_map_name, f.content))
        if not ephemeral_filename_mapping:
            return ephemeral_filename_mapping

        core_api = kubernetes.client.CoreV1Api(self._client)
        try:
            for config_map_name, content in ephemeral_files:
                config_map = kubernetes.client.V1ConfigMap(
                    metadata=kubernetes.client.V1ObjectMeta(
                        name=config_map_name,
                        namespace=workload.namespace,
                        labels=workload.labels,
                    ),
                    data={"content": content},
                )
                if envs.GPUSTACK_RUNTIME_DEPLOY_PRINT_CONVERSION:
                    clogger.info(
                        f"Creating configmap %s/%s:{os.linesep}%s",
                        workload.namespace,
                        config_map_name,
                        safe_yaml(config_map, indent=2, sort_keys=False),
                    )

                actual_config_map = None
                with contextlib.suppress(kubernetes.client.exceptions.ApiException):
                    actual_config_map = core_api.read_namespaced_config_map(
                        name=config_map_name,
                        namespace=workload.namespace,
                    )
                if not actual_config_map:
                    core_api.create_namespaced_config_map(
                        namespace=workload.namespace,
                        body=config_map,
                    )
                    logger.debug(
                        "Created configmap %s/%s",
                        workload.namespace,
                        config_map_name,
                    )
                elif not equal_config_maps(actual_config_map, config_map):
                    core_api.patch_namespaced_config_map(
                        name=config_map_name,
                        namespace=workload.namespace,
                        body={
                            "data": config_map.data,
                        },
                    )
                    logger.debug(
                        "Updated configmap %s/%s",
                        workload.namespace,
                        config_map_name,
                    )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to create configmap for workload {workload.name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return ephemeral_filename_mapping

    @staticmethod
    def _append_pod_volumes(
        pod: kubernetes.client.V1Pod,
        workload: KubernetesWorkloadPlan,
        ephemeral_filename_mapping: dict[tuple[int, str], str],
    ):
        """
        Append volumes into the Pod.
        """
        file_volumes: dict[str, kubernetes.client.V1Volume] = {}
        mount_volumes: dict[str, kubernetes.client.V1Volume] = {}
        pvc_volume_name_mapping: dict[str, str] = {}
        ephemeral_volume_name_mapping: dict[str, str] = {}
        host_path_volume_name_mapping: dict[str, str] = {}

        def _allocate_volume_name(base_key: str) -> str:
            key = base_key
            suffix = 1
            while key in mount_volumes:
                key = f"{base_key}-{suffix}"
                suffix += 1
            return key

        for ci, c in enumerate(workload.containers):
            for _fi, f in enumerate(c.files or []):
                if f.content is None and f.path:
                    # Host file, bind directly.
                    fp_hash = fnv1a_32_hex(f.path)
                    if fp_hash not in file_volumes:
                        file_volumes[fp_hash] = kubernetes.client.V1Volume(
                            name=f"f-{fp_hash}",
                            host_path=kubernetes.client.V1HostPathVolumeSource(
                                path=f.path,
                                type="File",
                            ),
                        )
                elif f.path:
                    # Ephemeral file, mount from ConfigMap.
                    fn = ephemeral_filename_mapping[(ci, f.path)]
                    if fn not in file_volumes:
                        file_volumes[fn] = kubernetes.client.V1Volume(
                            name=f"f-{fn}",
                            config_map=kubernetes.client.V1ConfigMapVolumeSource(
                                name=fn,
                                items=[
                                    kubernetes.client.V1KeyToPath(
                                        key="content",
                                        path=Path(f.path).name,
                                        mode=f.mode,
                                    ),
                                ],
                            ),
                        )
            for m in c.mounts or []:
                if not m.path:
                    continue
                if claim_name := m.claim_name:
                    # Existing PersistentVolumeClaim, deduplicated by exact claim name.
                    if claim_name not in pvc_volume_name_mapping:
                        pvc_key = _allocate_volume_name(
                            f"pvc-{fnv1a_32_hex(claim_name)}",
                        )
                        pvc_volume_name_mapping[claim_name] = pvc_key
                        mount_volumes[pvc_key] = kubernetes.client.V1Volume(
                            name=pvc_key,
                            persistent_volume_claim=kubernetes.client.V1PersistentVolumeClaimVolumeSource(
                                claim_name=claim_name,
                                read_only=(
                                    True
                                    if m.mode == ContainerMountModeEnum.ROX
                                    else None
                                ),
                            ),
                        )
                    elif m.mode != ContainerMountModeEnum.ROX:
                        # A writable mount sharing this PVC must not inherit volume-level readOnly.
                        pvc_key = pvc_volume_name_mapping[claim_name]
                        if mount_volumes[pvc_key].persistent_volume_claim:
                            mount_volumes[
                                pvc_key
                            ].persistent_volume_claim.read_only = None
                elif ephemeral := m.ephemeral_volume:
                    # Ephemeral volume, mount from emptyDir, deduplicated by ephemeral name.
                    if ephemeral not in ephemeral_volume_name_mapping:
                        vol_key = _allocate_volume_name(f"m-{ephemeral}")
                        ephemeral_volume_name_mapping[ephemeral] = vol_key
                        mount_volumes[vol_key] = kubernetes.client.V1Volume(
                            name=vol_key,
                            empty_dir=kubernetes.client.V1EmptyDirVolumeSource(),
                        )
                else:
                    # Host directory, bind directly, deduplicated by exact host path.
                    host_source = m.host_path or m.path
                    if host_source not in host_path_volume_name_mapping:
                        vol_key = _allocate_volume_name(
                            f"m-{fnv1a_32_hex(host_source)}",
                        )
                        host_path_volume_name_mapping[host_source] = vol_key
                        mount_volumes[vol_key] = kubernetes.client.V1Volume(
                            name=vol_key,
                            host_path=kubernetes.client.V1HostPathVolumeSource(
                                path=host_source,
                                type=(
                                    "DirectoryOrCreate"
                                    if m.mode != ContainerMountModeEnum.ROX
                                    else "Directory"
                                ),
                            ),
                        )
                    elif m.mode != ContainerMountModeEnum.ROX:
                        vol_key = host_path_volume_name_mapping[host_source]
                        if mount_volumes[vol_key].host_path:
                            mount_volumes[vol_key].host_path.type = "DirectoryOrCreate"

        if file_volumes or mount_volumes:
            pod.spec.volumes = pod.spec.volumes or []
            if file_volumes:
                pod.spec.volumes.extend(file_volumes.values())
            if mount_volumes:
                pod.spec.volumes.extend(mount_volumes.values())

        return (
            pvc_volume_name_mapping,
            ephemeral_volume_name_mapping,
            host_path_volume_name_mapping,
        )

    @staticmethod
    def _append_container_volume_mounts(
        container: kubernetes.client.V1Container,
        c: Container,
        ci: int,
        ephemeral_filename_mapping: dict[tuple[int, str], str],
        pvc_volume_name_mapping: dict[str, str],
        ephemeral_volume_name_mapping: dict[str, str],
        host_path_volume_name_mapping: dict[str, str],
    ):
        """
        Append volume mounts into the Container.
        """
        if files := c.files:
            container.volume_mounts = container.volume_mounts or []
            for _fi, f in enumerate(files):
                if f.content is None and f.path:
                    # Host file, mount directly.
                    fp_hash = fnv1a_32_hex(f.path)
                    container.volume_mounts.append(
                        kubernetes.client.V1VolumeMount(
                            name=f"f-{fp_hash}",
                            mount_path=f.path,
                            read_only=(True if f.mode < 0o600 else None),
                        ),
                    )
                elif f.path:
                    # Ephemeral file, mount from ConfigMap.
                    fn = ephemeral_filename_mapping[(ci, f.path)]
                    container.volume_mounts.append(
                        kubernetes.client.V1VolumeMount(
                            name=f"f-{fn}",
                            mount_path=f.path,
                            read_only=(True if f.mode < 0o600 else None),
                            sub_path=Path(f.path).name,
                        ),
                    )

        if mounts := c.mounts:
            container.volume_mounts = container.volume_mounts or []
            for m in mounts:
                if not m.path:
                    continue
                if claim_name := m.claim_name:
                    # Existing PersistentVolumeClaim.
                    container.volume_mounts.append(
                        kubernetes.client.V1VolumeMount(
                            name=pvc_volume_name_mapping[claim_name],
                            mount_path=m.path,
                            sub_path=m.subpath or None,
                            read_only=(
                                True if m.mode == ContainerMountModeEnum.ROX else None
                            ),
                        ),
                    )
                elif ephemeral := m.ephemeral_volume:
                    # Ephemeral volume, mount from emptyDir.
                    container.volume_mounts.append(
                        kubernetes.client.V1VolumeMount(
                            name=ephemeral_volume_name_mapping[ephemeral],
                            mount_path=m.path,
                            sub_path=m.subpath or None,
                            read_only=(
                                True if m.mode == ContainerMountModeEnum.ROX else None
                            ),
                        ),
                    )
                else:
                    # Host directory, mount directly.
                    host_source = m.host_path or m.path
                    container.volume_mounts.append(
                        kubernetes.client.V1VolumeMount(
                            name=host_path_volume_name_mapping[host_source],
                            mount_path=m.path,
                            sub_path=m.subpath or None,
                            read_only=(
                                True if m.mode == ContainerMountModeEnum.ROX else None
                            ),
                        ),
                    )

    @staticmethod
    def _parameterize_probe(
        check: ContainerCheck,
    ) -> kubernetes.client.V1Probe:
        """
        Parameterize a ContainerCheck into a Kubernetes V1Probe.

        Returns:
            A V1Probe object representing the health check.

        Raises:
            ValueError:
                If the ContainerCheck is invalid.

        """
        probe = kubernetes.client.V1Probe(
            initial_delay_seconds=check.delay,
            period_seconds=check.interval,
            timeout_seconds=check.timeout,
            failure_threshold=check.retries,
            success_threshold=1,
        )

        configured = False
        for attr_k in ["execution", "tcp", "http", "https"]:
            attr_v = getattr(check, attr_k, None)
            if not attr_v:
                continue
            configured = True
            match attr_k:
                case "execution":
                    probe.exec = kubernetes.client.V1ExecAction(
                        command=attr_v.command,
                    )
                case "tcp":
                    probe.tcp_socket = kubernetes.client.V1TCPSocketAction(
                        port=attr_v.port,
                        host=attr_v.host,
                    )
                case "http" | "https":
                    probe.http_get = kubernetes.client.V1HTTPGetAction(
                        path=attr_v.path or "/",
                        port=attr_v.port or 80,
                        host=attr_v.host,
                        scheme="HTTPS" if attr_k == "https" else "HTTP",
                        http_headers=[
                            kubernetes.client.V1HTTPHeader(name=h.name, value=h.value)
                            for h in (attr_v.headers or [])
                        ],
                    )
            break
        if not configured:
            msg = "Invalid health check configuration"
            raise ValueError(msg)

        return probe

    def _probe_node_allocatable(self) -> dict[str, str] | None:
        """
        Read the allocatable resources of the node this deployer targets,
        so the injection policy can tell whether a device plugin runs there.

        Reads through ``list_node`` rather than ``read_node`` so it needs no
        permission beyond the list the deployer already requires to resolve a
        default node name. With no node configured it reads the same first node
        ``_get_default_node_name`` would, and remembers it, so resolving the
        default costs one call rather than two.

        Returns:
            The node's allocatable resources, or None when the node cannot be
            read -- no permission, API error, or no node at all -- so the
            caller can tell "advertises nothing" from "could not look".

        """
        core_api = kubernetes.client.CoreV1Api(self._client)
        try:
            nodes = core_api.list_node(
                field_selector=(
                    f"metadata.name={self._node_name}" if self._node_name else None
                ),
                limit=1,
            )
        except kubernetes.client.exceptions.ApiException as e:
            clogger.warning(
                "Failed to read node allocatable resources"
                "%s, assuming a device plugin is present",
                _detail_api_call_error(e),
            )
            return None

        if not nodes.items:
            return None

        node = nodes.items[0]
        if not self._node_name:
            self._node_name = node.metadata.name
        return node.status.allocatable or {}

    _resource_injection_policy: Literal["env", "kdp"] | None = None
    """Resolved policy on the deployment instance dedicated to one workload."""

    _probed_node_allocatable: dict[str, str] | None | object = _UNPROBED
    """Cached node allocatable snapshot for a single workload deployment."""

    def _get_probed_node_allocatable(self) -> dict[str, str] | None:
        """
        Return the target node's allocatable resources, probing at most once
        per workload deployment instance.

        Returns:
            The node's allocatable resources, or None if unavailable.

        """
        if self._probed_node_allocatable is _UNPROBED:
            self._probed_node_allocatable = self._probe_node_allocatable()
        return self._probed_node_allocatable

    def _append_rdma_options(
        self,
        container: kubernetes.client.V1Container,
        c: Container,
    ) -> None:
        """
        Inject shared RDMA resources and IPC_LOCK capability onto a
        non-privileged container when RDMA is enabled and the target node
        advertises shared RDMA capacity.
        """
        is_privileged = bool(
            container.security_context and container.security_context.privileged,
        )
        if not bool(getattr(c, "rdma", False)) or is_privileged:
            return

        rdma_count = _resolve_rdma_shared_count(self._get_probed_node_allocatable())
        if rdma_count <= 0:
            return

        reqs = dict(
            (container.resources.requests if container.resources else None) or {},
        )
        lims = dict(
            (container.resources.limits if container.resources else None) or {},
        )
        if not _has_rdma_resource(reqs):
            reqs[_RDMA_SHARED_RESOURCE_KEY] = str(rdma_count)
        if not _has_rdma_resource(lims):
            lims[_RDMA_SHARED_RESOURCE_KEY] = str(rdma_count)
        if container.resources:
            container.resources.requests = reqs
            container.resources.limits = lims
        else:
            container.resources = kubernetes.client.V1ResourceRequirements(
                requests=reqs,
                limits=lims,
            )

        security = container.security_context or kubernetes.client.V1SecurityContext(
            privileged=False,
        )
        if security.privileged is None:
            security.privileged = False
        capabilities = security.capabilities or kubernetes.client.V1Capabilities()
        cap_add = list(capabilities.add or [])
        if "IPC_LOCK" not in {cap.upper().removeprefix("CAP_") for cap in cap_add}:
            cap_add.append("IPC_LOCK")
        capabilities.add = cap_add
        security.capabilities = capabilities
        container.security_context = security

    def _resolve_resource_injection_policy(self) -> str:
        """
        Resolve the resource injection policy for this deployer, probing the
        target node when the configured policy is "auto".

        Returns:
            The resource injection policy.

        """
        if self._resource_injection_policy is not None:
            return self._resource_injection_policy
        return get_resource_injection_policy(self._probe_node_allocatable)

    def _get_default_node_name(self) -> str:
        """
        Get the default node name of the cluster.

        Returns:
            The name of the first node in the cluster.

        Raises:
            OperationError:
                If retrieving the node name fails.

        """
        core_api = kubernetes.client.CoreV1Api(self._client)
        try:
            nodes = core_api.list_node(limit=1)
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to get the default node name of the cluster{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            if nodes.items:
                return nodes.items[0].metadata.name
            msg = "Failed to get the default node name of the cluster: No nodes found"
            raise OperationError(msg)

    def _apply_image_pull_secret(
        self,
        registry: str,
        username: str,
        password: str,
    ) -> str:
        """
        Apply image pull secret for pulling container images.

        Args:
            registry:
                The container registry URL.
            username:
                The username for the container registry.
            password:
                The password for the container registry.

        Returns:
            The name of the created image pull secret.

        Raises:
            OperationError:
                If creating the image pull secret fails.

        """
        core_api = kubernetes.client.CoreV1Api(self._client)

        auth = f"{username}:{password}"
        auth_b64 = base64_encode(auth)

        docker_config = {
            "auths": {
                registry: {
                    "username": username,
                    "password": password,
                    "auth": auth_b64,
                },
            },
        }
        docker_config_json = json.dumps(docker_config)
        docker_config_json_b64 = base64_encode(docker_config_json)

        secret_name = f"gpustack-ips-{fnv1a_64_hex(registry + auth_b64)}"
        secret_namespace = envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE

        secret = kubernetes.client.V1Secret(
            metadata=kubernetes.client.V1ObjectMeta(
                name=secret_name,
                namespace=secret_namespace,
            ),
            data={".dockerconfigjson": docker_config_json_b64},
            type="kubernetes.io/dockerconfigjson",
        )

        try:
            actual_secret = None
            with contextlib.suppress(kubernetes.client.exceptions.ApiException):
                actual_secret = core_api.read_namespaced_secret(
                    name=secret_name,
                    namespace=secret_namespace,
                )
            if not actual_secret:
                core_api.create_namespaced_secret(
                    namespace=secret_namespace,
                    body=secret,
                )
                logger.debug(
                    "Created image pull secret %s/%s",
                    secret_namespace,
                    secret_name,
                )
            elif not equal_secrets(actual_secret, secret):
                core_api.patch_namespaced_secret(
                    name=secret_name,
                    namespace=secret_namespace,
                    body={
                        "data": secret.data,
                    },
                )
                logger.debug(
                    "Updated image pull secret %s/%s",
                    secret_namespace,
                    secret_name,
                )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to create image pull secret{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return secret_name

    def _create_service(
        self,
        workload: KubernetesWorkloadPlan,
    ):
        """
        Create Kubernetes Service for the workload.

        Returns:
            The created Service object, or None if no ports are defined.

        Raises:
            OperationError:
                If creating the Service fails.

        """
        ports: dict[str, ContainerPort] = {}
        for c in workload.containers:
            if c.profile == ContainerProfileEnum.RUN and c.ports:
                for p in c.ports:
                    pn = f"{p.protocol.lower()}-{p.external or p.internal}".lower()
                    if pn not in ports:
                        ports[pn] = p
        if not ports:
            return None

        service_name = workload.name_rfc1123_guard

        service = kubernetes.client.V1Service(
            metadata=kubernetes.client.V1ObjectMeta(
                name=service_name,
                namespace=workload.namespace,
                labels=workload.labels,
            ),
            spec=kubernetes.client.V1ServiceSpec(
                selector=workload.labels,
                type=workload.service_type,
                ports=[
                    kubernetes.client.V1ServicePort(
                        name=pn,
                        protocol=p.protocol.value,
                        port=p.external or p.internal,
                        target_port=p.internal,
                    )
                    for pn, p in ports.items()
                ],
            ),
        )
        if envs.GPUSTACK_RUNTIME_DEPLOY_PRINT_CONVERSION:
            clogger.info(
                f"Creating service %s/%s:{os.linesep}%s",
                workload.namespace,
                service_name,
                safe_yaml(service, indent=2, sort_keys=False),
            )

        core_api = kubernetes.client.CoreV1Api(self._client)
        try:
            actual_service = None
            with contextlib.suppress(kubernetes.client.exceptions.ApiException):
                actual_service = core_api.read_namespaced_service(
                    name=service_name,
                    namespace=workload.namespace,
                )
            if not actual_service:
                service = core_api.create_namespaced_service(
                    namespace=workload.namespace,
                    body=service,
                )
                logger.debug(
                    "Created service %s/%s",
                    workload.namespace,
                    service_name,
                )
            elif not equal_services(actual_service, service):
                service = core_api.patch_namespaced_service(
                    name=service_name,
                    namespace=workload.namespace,
                    body={
                        "spec": service.spec,
                    },
                )
                logger.debug(
                    "Updated service %s/%s",
                    workload.namespace,
                    service_name,
                )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to create service for workload {workload.name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return service

    def _record_ascend_env_injection(
        self,
        injection: _AscendEnvInjection,
        ren: str,
        resource_values: list[str],
        *,
        all_devices: bool,
    ) -> None:
        """
        Record per-container Ascend driver, A5 conditional mount, and A5
        ``HCCL_TOPO_FILE_PATH`` requirements for Env-injected Ascend devices.
        """
        if self.get_manufacturer(ren) != ManufacturerEnum.ASCEND:
            return
        injection.needs_driver_mount = True
        if any(
            is_ascend_a5_arch_family(family)
            for family in self.get_device_arch_families(
                ren,
                resource_values,
                all_devices=all_devices,
            )
        ):
            injection.needs_a5_mounts = True
            if not injection.hccl_topo_file_path:
                injection.hccl_topo_file_path = self.get_hccl_topo_file_path(ren)

    @staticmethod
    def _apply_ascend_env_injections(
        pod: kubernetes.client.V1Pod,
        injections: dict[tuple[bool, str], _AscendEnvInjection],
    ) -> None:
        """
        Apply post-mirror Ascend Env defaults onto eligible containers and Pod
        volumes: default ``HCCL_TOPO_FILE_PATH`` and overlap-safe read-only
        ``hostPath`` mounts for ``/usr/local/Ascend/driver`` and Ascend A5
        conditional host paths.
        """
        if not injections:
            return

        any_driver = any(inj.needs_driver_mount for inj in injections.values())
        any_a5 = any(inj.needs_a5_mounts for inj in injections.values())

        if any_a5:
            # ascend-docker-runtime mounts /etc/hccl_rootinfo.json on presence
            # under Env injection without version checking; warn once per process.
            warn_incompatible_ascend_ranktable()

        driver_path = resolve_ascend_driver_mount() if any_driver else None
        a5_paths = resolve_ascend_a5_conditional_mounts() if any_a5 else []

        # Keep a fixed canonical order so equal_pods stays deterministic.
        pod_candidate_paths: list[str] = []
        if driver_path:
            pod_candidate_paths.append(driver_path)
        for path in a5_paths:
            if path not in pod_candidate_paths:
                pod_candidate_paths.append(path)

        existing_volumes_by_name = {v.name: v for v in (pod.spec.volumes or [])}
        reserved_volume_names: set[str] = set(existing_volumes_by_name)
        volume_names_by_path: dict[str, str] = {}
        reused_volume_names: set[str] = set()
        for path in pod_candidate_paths:
            host_path_type = _ASCEND_HOST_MOUNT_TYPES.get(path)
            if host_path_type is None:
                continue
            base_name = f"{_ASCEND_HOST_VOLUME_PREFIX}{fnv1a_32_hex(path)}"
            existing_vol = existing_volumes_by_name.get(base_name)
            if (
                existing_vol is not None
                and existing_vol.host_path is not None
                and existing_vol.host_path.path == path
                and existing_vol.host_path.type == host_path_type
            ):
                volume_names_by_path[path] = base_name
                reused_volume_names.add(base_name)
                continue
            candidate_name = base_name
            suffix = 1
            while candidate_name in reserved_volume_names:
                candidate_name = f"{base_name}-{suffix}"
                suffix += 1
            volume_names_by_path[path] = candidate_name
            reserved_volume_names.add(candidate_name)

        mounted_paths: set[str] = set()
        containers_with_kind: list[tuple[bool, kubernetes.client.V1Container]] = [
            *((True, c) for c in (pod.spec.init_containers or [])),
            *((False, c) for c in (pod.spec.containers or [])),
        ]

        for is_init, container in containers_with_kind:
            inj = injections.get((is_init, container.name))
            if inj is None:
                continue

            if inj.hccl_topo_file_path:
                existing_env_names = {e.name for e in (container.env or [])}
                if HCCL_TOPO_FILE_PATH_ENV not in existing_env_names:
                    container.env = container.env or []
                    container.env.append(
                        kubernetes.client.V1EnvVar(
                            name=HCCL_TOPO_FILE_PATH_ENV,
                            value=inj.hccl_topo_file_path,
                        ),
                    )

            candidate_paths: list[str] = []
            if inj.needs_driver_mount and driver_path:
                candidate_paths.append(driver_path)
            if inj.needs_a5_mounts:
                for path in a5_paths:
                    if path not in candidate_paths:
                        candidate_paths.append(path)
            if not candidate_paths:
                continue

            existing_mount_paths = [
                f"/{m.mount_path.strip().lstrip('/')}"
                for m in (container.volume_mounts or [])
                if m.mount_path and m.mount_path.strip()
            ]
            new_mounts: list[kubernetes.client.V1VolumeMount] = []
            for path in candidate_paths:
                if path not in _ASCEND_HOST_MOUNT_TYPES:
                    logger.debug(
                        "Skipping Ascend host mount %s for container '%s': "
                        "unsupported hostPath mount type mapping",
                        path,
                        container.name,
                    )
                    continue
                if any(
                    mount_paths_overlap(existing, path)
                    for existing in existing_mount_paths
                ):
                    logger.debug(
                        "Skipping Ascend host mount %s for container '%s': "
                        "overlaps existing mount",
                        path,
                        container.name,
                    )
                    continue
                volume_name = volume_names_by_path[path]
                new_mounts.append(
                    kubernetes.client.V1VolumeMount(
                        name=volume_name,
                        mount_path=path,
                        read_only=True,
                    ),
                )
                existing_mount_paths.append(path)
                mounted_paths.add(path)

            if new_mounts:
                container.volume_mounts = container.volume_mounts or []
                container.volume_mounts.extend(new_mounts)

        if not mounted_paths:
            return

        pod.spec.volumes = pod.spec.volumes or []
        for path in pod_candidate_paths:
            if path not in mounted_paths:
                continue
            volume_name = volume_names_by_path[path]
            if volume_name in reused_volume_names:
                continue
            pod.spec.volumes.append(
                kubernetes.client.V1Volume(
                    name=volume_name,
                    host_path=kubernetes.client.V1HostPathVolumeSource(
                        path=path,
                        type=_ASCEND_HOST_MOUNT_TYPES[path],
                    ),
                ),
            )

    def _get_env_runtime_class_key(
        self,
        ren: str,
        resource_key: str,
    ) -> str | None:
        """
        Return the RuntimeClass resource key hint for an Env-mode request.

        Scoped strictly to Enflame so existing mapped vendors do not gain
        unexpected NodeV1Api RuntimeClass lookups under Env injection.
        """
        if self.get_manufacturer(ren) != ManufacturerEnum.ENFLAME:
            return None
        material = self._get_materials().get(ren)
        if material and material.cdi:
            return material.cdi
        if cdi_key := envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_CDI.get(
            resource_key,
        ):
            return cdi_key
        for rk, mapped_ren in (
            envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES or {}
        ).items():
            if mapped_ren == ren and (
                cdi_key := envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_CDI.get(rk)
            ):
                return cdi_key
        return None

    def _parameterize_container_resources(
        self,
        container: kubernetes.client.V1Container,
        c: Container,
        *,
        kdp: bool,
        kdp_selection: _KdpDeviceSelection,
        env_runtime_class_keys: list[str] | None = None,
    ) -> _AscendEnvInjection | None:
        """
        Parameterize container resources and visible-device environment
        variables, returning per-container Ascend Env injection requirements
        when applicable.
        """
        if not c.resources:
            return None

        ascend_injection = _AscendEnvInjection()
        fmt = "kdp" if kdp else "plain"
        resources: dict[str, str] = {}

        for r_k, r_v in c.resources.items():
            if r_k in ("cpu", "memory"):
                resources[r_k] = str(r_v)
                continue

            if (
                r_k
                in envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES
            ):
                # Set env if resource key is mapped.
                runtime_envs = [
                    envs.GPUSTACK_RUNTIME_DEPLOY_RESOURCE_KEY_MAP_RUNTIME_VISIBLE_DEVICES[
                        r_k
                    ],
                ]
            elif r_k == envs.GPUSTACK_RUNTIME_DEPLOY_AUTOMAP_RESOURCE_KEY:
                # Set env if auto-mapping key is matched.
                runtime_envs = self.get_runtime_envs()
            else:
                resources[r_k] = str(r_v)
                continue

            resource_values = parse_resource_values(r_v)
            if not resource_values:
                continue

            all_requested = resource_values == ["all"]

            privileged = bool(
                container.security_context and container.security_context.privileged,
            )
            if not kdp and any(
                self.get_manufacturer(ren) == ManufacturerEnum.DENGLIN
                for ren in runtime_envs
            ):
                msg = (
                    f"Cannot create container {c.name}: "
                    "Denglin devices require dlrt, which Kubernetes Env "
                    "injection does not configure "
                    f"(requested {r_k}={r_v})"
                )
                raise OperationError(msg)

            # Request devices.
            if all_requested:
                # Configure privileged.
                if not kdp:
                    container.security_context = (
                        container.security_context
                        or kubernetes.client.V1SecurityContext()
                    )
                    container.security_context.privileged = True
                # Request all devices.
                for ren in runtime_envs:
                    r_vs = self.get_runtime_visible_devices(ren, fmt)
                    if not r_vs:
                        msg = (
                            f"Cannot create container {c.name}: "
                            f"no detected devices for {ren} "
                            f"(requested {r_k}={r_v})"
                        )
                        raise OperationError(msg)
                    if kdp:
                        kdp_selection.all_requested = True
                        # Request quantity of devices as resources for KDP to schedule on the correct nodes.
                        resources.update(r_vs)
                        continue
                    # Request device via visible devices env.
                    _upsert_env_var(
                        container.env,
                        ren,
                        self.format_env_visible_devices(
                            ren,
                            r_vs,
                            all_or_privileged=True,
                        ),
                    )
                    self._record_ascend_env_injection(
                        ascend_injection,
                        ren,
                        resource_values,
                        all_devices=True,
                    )
                    if (
                        env_runtime_class_keys is not None
                        and (rc_key := self._get_env_runtime_class_key(ren, r_k))
                        and rc_key not in env_runtime_class_keys
                    ):
                        env_runtime_class_keys.append(rc_key)
            else:
                # Request specific devices.
                for ren in runtime_envs:
                    if kdp:
                        r_vs = self.map_runtime_visible_devices(
                            ren,
                            resource_values,
                            fmt,
                        )
                        if not r_vs:
                            msg = (
                                f"Cannot create container {c.name}: "
                                f"no detected devices for {ren} "
                                f"(requested {r_k}={r_v})"
                            )
                            raise OperationError(msg)
                        # Accumulate selected devices across containers and
                        # runtimes so multi-container Pods emit a merged set.
                        kdp_selection.selected_devices.extend(resource_values)
                        # Request quantity of devices as resources for KDP to schedule on the correct nodes.
                        resources.update(r_vs)
                        continue

                    if not privileged and (
                        no_env_vendor := _NO_ENV_RUNTIME_KDP_RESOURCES.get(
                            self.get_manufacturer(ren),
                        )
                    ):
                        # Nothing reads the visible devices variable for these
                        # vendors, as there is no OCI container runtime for them:
                        # the container would start without any device.
                        vendor_name, kdp_resource = no_env_vendor
                        msg = (
                            f"Cannot create container {c.name}: "
                            f"{vendor_name} devices can only be requested by a "
                            "privileged container or through a Kubernetes "
                            f"device plugin advertising {kdp_resource} (set "
                            "GPUSTACK_RUNTIME_KUBERNETES_RESOURCE_INJECTION_POLICY=KDP), "
                            "as there is no container runtime that injects "
                            "them via environment variables "
                            f"(requested {r_k}={r_v})"
                        )
                        raise OperationError(msg)

                    # Request all devices if privileged,
                    # otherwise, normalize requested devices.
                    if privileged:
                        r_vs = self.get_runtime_visible_devices(ren, fmt)
                    else:
                        r_vs = self.map_runtime_visible_devices(
                            ren,
                            resource_values,
                            fmt,
                        )
                    if not r_vs:
                        msg = (
                            f"Cannot create container {c.name}: "
                            f"no detected devices for {ren} "
                            f"(requested {r_k}={r_v})"
                        )
                        raise OperationError(msg)
                    _upsert_env_var(
                        container.env,
                        ren,
                        self.format_env_visible_devices(
                            ren,
                            r_vs,
                            all_or_privileged=privileged,
                        ),
                    )
                    self._record_ascend_env_injection(
                        ascend_injection,
                        ren,
                        resource_values,
                        all_devices=privileged,
                    )
                    if (
                        env_runtime_class_keys is not None
                        and (rc_key := self._get_env_runtime_class_key(ren, r_k))
                        and rc_key not in env_runtime_class_keys
                    ):
                        env_runtime_class_keys.append(rc_key)

            # Configure runtime device access environment variables.
            if not kdp and not all_requested and privileged:
                b_vs = self.map_backend_visible_devices(
                    runtime_envs,
                    resource_values,
                )
                for be, be_v in b_vs.items():
                    _upsert_env_var(container.env, be, be_v)

            # Pin the device ordering whenever the container ends up
            # seeing more than one device, so its numbering stays
            # aligned with the detection.
            # That covers every multi-device request, not only "all":
            # any container holding several devices numbers them
            # itself, and a performance-sorted default reshuffles those
            # ordinals on a heterogeneous host.
            # Requesting all devices is measured rather than
            # special-cased -- including under KDP, where the device
            # plugin allocates every device of the node and the
            # container still enumerates all of them -- because a
            # single-device host has nothing to reorder.
            # A privileged container sees every device of the host
            # whatever it requested, so it pins regardless.
            # Never overwrite the ordering declared by the container.
            if (
                privileged
                or self.count_requested_devices(runtime_envs, resource_values) > 1
            ):
                declared_envs = {e.name for e in container.env}
                container.env.extend(
                    [
                        kubernetes.client.V1EnvVar(
                            name=o_k,
                            value=o_v,
                        )
                        for o_k, o_v in self.map_visible_devices_ordering(
                            runtime_envs,
                        ).items()
                        if o_k not in declared_envs
                    ],
                )

        container.resources = kubernetes.client.V1ResourceRequirements(
            limits=(resources if resources else None),
            requests=(resources if resources else None),
        )

        if (
            ascend_injection.needs_driver_mount
            or ascend_injection.needs_a5_mounts
            or ascend_injection.hccl_topo_file_path
        ):
            return ascend_injection
        return None

    def _create_pod(
        self,
        workload: KubernetesWorkloadPlan,
        ephemeral_filename_mapping: dict[tuple[int, str], str],
    ) -> kubernetes.client.V1Pod:
        """
        Create Kubernetes Pod for the workload.

        Returns:
            The created Pod object.

        Raises:
            ValueError:
                If the workload is invalid.
            OperationError:
                If creating the Pod fails.

        """
        pod_name = workload.name_rfc1123_guard
        uses_ascend_a5 = workload_uses_ascend_a5(
            self,
            workload,
            device_plugin=True,
        )
        resolved_host_pid = _resolve_host_pid(workload, uses_ascend_a5)

        pod = kubernetes.client.V1Pod(
            metadata=kubernetes.client.V1ObjectMeta(
                name=pod_name,
                namespace=workload.namespace,
                labels=workload.labels or {},
                annotations=dict(workload.annotations or {}),
            ),
            spec=kubernetes.client.V1PodSpec(
                containers=[],
                host_network=workload.host_network,
                dns_policy=(
                    "ClusterFirstWithHostNet" if workload.host_network else None
                ),
                host_ipc=workload.host_ipc,
                # The API server rejects hostPID together with
                # shareProcessNamespace, and a resolved host namespace makes
                # the shared one moot: emit only the winner.
                host_pid=resolved_host_pid,
                share_process_namespace=(workload.pid_shared and not resolved_host_pid),
                termination_grace_period_seconds=workload.termination_grace_period_seconds,
                node_name=self._node_name,
                automount_service_account_token=False,
                volumes=(
                    [
                        kubernetes.client.V1Volume(
                            name="dshm",
                            empty_dir=kubernetes.client.V1EmptyDirVolumeSource(
                                medium="Memory",
                                size_limit=workload.shm_size,
                            ),
                        ),
                    ]
                    if not workload.host_ipc and workload.shm_size
                    else None
                ),
                security_context=kubernetes.client.V1PodSecurityContext(
                    run_as_user=workload.run_as_user,
                    run_as_group=workload.run_as_group,
                    fs_group=workload.fs_group,
                    sysctls=(
                        [
                            kubernetes.client.V1Sysctl(name=k, value=v)
                            for k, v in (workload.sysctls or {}).items()
                        ]
                        if workload.sysctls
                        else None
                    ),
                ),
            ),
        )

        # Create dedicated image pull secret if needed, and attach to the Pod.
        for c in workload.containers:
            if c.profile != ContainerProfileEnum.RUN:
                continue
            usernm = passwd = None
            for e in c.envs or []:
                if (
                    e.name
                    == "GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_USERNAME"
                ):
                    usernm = e.value
                elif (
                    e.name
                    == "GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_PASSWORD"
                ):
                    passwd = e.value
                if usernm and passwd:
                    reg, _, _, _ = parse_image(c.image)
                    reg = reg or "index.docker.io"
                    self._image_pull_secret = self._apply_image_pull_secret(
                        registry=f"https://{reg}/v1/",
                        username=usernm,
                        password=passwd,
                    )
                    break

        if self._image_pull_secret:
            pod.spec.image_pull_secrets = [
                kubernetes.client.V1LocalObjectReference(
                    name=self._image_pull_secret,
                ),
            ]

        # Parameterize volumes
        (
            pvc_volume_name_mapping,
            ephemeral_volume_name_mapping,
            host_path_volume_name_mapping,
        ) = self._append_pod_volumes(
            pod,
            workload,
            ephemeral_filename_mapping,
        )

        # Resolve the injection policy once per Pod: under "auto" it probes the
        # target node, and every container of the Pod lands on that same node.
        if self._resource_injection_policy is not None:
            kdp = self._resource_injection_policy == "kdp"
        else:
            self._probed_node_allocatable = _UNPROBED
            workload_policy = getattr(workload, "resource_injection_policy", None)
            resolved_policy = (
                get_resource_injection_policy(
                    self._get_probed_node_allocatable,
                    policy=workload_policy,
                )
                if workload_policy is not None
                else get_resource_injection_policy(self._get_probed_node_allocatable)
            )
            kdp = resolved_policy == "kdp"

        ascend_env_injections: dict[tuple[bool, str], _AscendEnvInjection] = {}
        caller_annotations = frozenset((workload.annotations or {}).keys())
        kdp_selection = _KdpDeviceSelection()
        env_runtime_class_keys: list[str] = []

        cnt_init, cnt_run = -1, -1
        for ci, c in enumerate(workload.containers):
            # Annotate container info.
            if c.profile == ContainerProfileEnum.INIT:
                cnt_init += 1
                container_annotate_prefix = f"{_LABEL_COMPONENT}-init-{cnt_init}"
            else:
                cnt_run += 1
                container_annotate_prefix = f"{_LABEL_COMPONENT}-run-{cnt_run}"
            pod.metadata.annotations[f"{container_annotate_prefix}-name"] = c.name

            container_name = c.name_rfc1123_guard

            container = kubernetes.client.V1Container(
                name=container_name,
                image=c.image,
                image_pull_policy=c.image_pull_policy,
            )

            if c.profile == ContainerProfileEnum.INIT:
                # Set the restart policy of the INIT container.
                container.restart_policy = c.restart_policy.value
            elif not pod.spec.restart_policy:
                # Set the pod-level restart policy from the first RUN container.
                pod.spec.restart_policy = c.restart_policy.value

            # Parameterize execution
            if c.execution:
                container.working_dir = c.execution.working_dir
                container.command = c.execution.command
                container.args = c.execution.args
                container.security_context = kubernetes.client.V1SecurityContext(
                    run_as_user=c.execution.run_as_user,
                    run_as_group=c.execution.run_as_group,
                    read_only_root_filesystem=c.execution.readonly_rootfs,
                    privileged=_resolve_privileged(c, kdp),
                    capabilities=(
                        kubernetes.client.V1Capabilities(
                            add=(
                                list(c.execution.capabilities.add)
                                if c.execution.capabilities.add
                                else None
                            ),
                            drop=(
                                list(c.execution.capabilities.drop)
                                if c.execution.capabilities.drop
                                else None
                            ),
                        )
                        if c.execution.capabilities
                        else None
                    ),
                )

            # Parameterize environment variables
            container.env = [
                kubernetes.client.V1EnvVar(name=e.name, value=e.value)
                for e in c.envs or []
                if not e.name.startswith("GPUSTACK_RUNTIME_DEPLOY_")
            ]

            # Parameterize resources
            if ascend_injection := self._parameterize_container_resources(
                container,
                c,
                kdp=kdp,
                kdp_selection=kdp_selection,
                env_runtime_class_keys=env_runtime_class_keys,
            ):
                ascend_env_injections[
                    (c.profile == ContainerProfileEnum.INIT, container_name)
                ] = ascend_injection

            # Parameterize RDMA resources and locked-memory capability
            self._append_rdma_options(container, c)

            # Parameterize mounts
            self._append_container_volume_mounts(
                container,
                c,
                ci,
                ephemeral_filename_mapping,
                pvc_volume_name_mapping,
                ephemeral_volume_name_mapping,
                host_path_volume_name_mapping,
            )

            # Parameterize ports
            if c.ports:
                container.ports = [
                    kubernetes.client.V1ContainerPort(
                        container_port=p.internal,
                        host_port=(
                            p.external or p.internal if workload.host_network else None
                        ),
                        protocol=p.protocol.value,
                    )
                    for p in c.ports
                ]

            # Parameterize health checks
            if c.profile == ContainerProfileEnum.RUN and c.checks:
                # Find the first teardown-enabled check,
                # make it as the liveness probe.
                chk = next(
                    (chk for chk in c.checks if chk.teardown),
                    None,
                )
                if chk:
                    container.liveness_probe = self._parameterize_probe(chk)

                # Find the first non-teardown-enabled check,
                # make it as the readiness probe.
                chk = next(
                    (chk for chk in c.checks if not chk.teardown),
                    None,
                )
                if chk:
                    container.readiness_probe = self._parameterize_probe(chk)

            # Concat shared memory volume if needed.
            if not workload.host_ipc and workload.shm_size:
                if not container.volume_mounts:
                    container.volume_mounts = []
                container.volume_mounts.append(
                    kubernetes.client.V1VolumeMount(
                        name="dshm",
                        mount_path="/dev/shm",  # noqa: S108
                    ),
                )

            _set_privilege_escalation(container)

            # Append the container.
            if c.profile == ContainerProfileEnum.INIT:
                pod.spec.init_containers = pod.spec.init_containers or []
                pod.spec.init_containers.append(container)
            else:
                pod.spec.containers.append(container)

        # equal_pods intentionally ignores annotations for zero-restart upgrades.
        # Changing required-index alone therefore won't recreate an existing Pod.
        emit_required = (
            kdp and _ANNOTATION_REQUIRED_DEVICE_INDEX not in caller_annotations
        )
        if emit_required and kdp_selection.all_requested:
            logger.debug(
                "Suppressing required-index for Pod %s because a container requested all devices",
                pod_name,
            )
        if kdp and kdp_selection.selected_devices:
            selected = list(dict.fromkeys(kdp_selection.selected_devices))
            selected_devices = ",".join(selected)
            # Older operators match preferred-index literally. Require canonical
            # decimal indices so both generations interpret the same card set.
            if emit_required and not kdp_selection.all_requested:
                if all(
                    re.fullmatch("0|[1-9][0-9]{0,18}", v) and int(v) < 2**63
                    for v in selected
                ):
                    pod.metadata.annotations[_ANNOTATION_REQUIRED_DEVICE_INDEX] = (
                        selected_devices
                    )
                else:
                    logger.warning(
                        "Suppressing strict placement (required-index) for Pod %s "
                        "due to non-integer or non-canonical device index tokens %r, "
                        "falling back to preferred-index",
                        pod_name,
                        selected_devices,
                    )
            if _ANNOTATION_PREFERRED_DEVICE_INDEX not in caller_annotations:
                pod.metadata.annotations[_ANNOTATION_PREFERRED_DEVICE_INDEX] = (
                    selected_devices
                )

        core_api = kubernetes.client.CoreV1Api(self._client)
        try:
            _apply_instance_type_admission(pod, workload.instance_type)
            _pin_pod_for_kueue(pod, self._node_name)

            if env_runtime_class_keys:
                _resolve_runtime_class_name(pod, self._client, env_runtime_class_keys)
            else:
                _resolve_runtime_class_name(pod, self._client)
            pod = self._mutate_create_pod(pod)
            self._apply_ascend_env_injections(pod, ascend_env_injections)
            if envs.GPUSTACK_RUNTIME_DEPLOY_PRINT_CONVERSION:
                clogger.info(
                    f"Creating pod %s/%s:{os.linesep}%s",
                    workload.namespace,
                    pod_name,
                    safe_yaml(pod, indent=2, sort_keys=False),
                )

            actual_pod = None
            try:
                actual_pod = core_api.read_namespaced_pod(
                    name=pod_name,
                    namespace=workload.namespace,
                )
            except kubernetes.client.exceptions.ApiException as e:
                if e.status != 404:
                    raise
            if not actual_pod:
                pod = core_api.create_namespaced_pod(
                    namespace=workload.namespace,
                    body=pod,
                )
                logger.debug(
                    "Created pod %s/%s",
                    workload.namespace,
                    pod_name,
                )
            elif not equal_pods(actual_pod, pod):
                # Delete only the observed Pod, then confirm it is gone.
                try:
                    core_api.delete_namespaced_pod(
                        name=pod_name,
                        namespace=workload.namespace,
                        body=kubernetes.client.V1DeleteOptions(
                            preconditions=kubernetes.client.V1Preconditions(
                                uid=actual_pod.metadata.uid,
                            ),
                        ),
                    )
                except kubernetes.client.exceptions.ApiException as e:
                    if e.status != 404:
                        raise
                _wait_for_pod_deletion(core_api, actual_pod, workload.namespace)
                pod = core_api.create_namespaced_pod(
                    namespace=workload.namespace,
                    body=pod,
                )
                logger.debug(
                    "Updated pod %s/%s",
                    workload.namespace,
                    pod_name,
                )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to create pod for workload {workload.name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        except OperationError:
            raise
        except Exception as e:
            msg = f"Failed to create pod for workload {workload.name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return pod

    def __init__(self):
        super().__init__(_NAME)
        self._client = self._get_client()
        self._node_name = envs.GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME
        self._runtime_uuid_values_allowed: bool | None = None
        self._deployment_lock = Lock()
        self._materials_cache: dict[str, dict[str, DevicesMaterial]] = {}
        self._materials_locks = {policy: Lock() for policy in ("env", "kdp")}

    def _get_materials(self) -> dict[str, DevicesMaterial]:
        """
        Reuse device materials built for the same resolved injection policy.
        """
        if self._materials is not None:
            return self._materials
        policy = self._resolve_resource_injection_policy()
        with self._materials_locks[policy]:
            if policy not in self._materials_cache:
                self._runtime_uuid_values_allowed = policy != "kdp"
                materials = self._prepare()
                if self._materials is not None:
                    self._materials_cache[policy] = self._materials
                return materials
            self._materials = self._materials_cache[policy]
            return self._materials

    @property
    def allowed_runtime_uuid_values(self) -> bool:
        # Device materials and UUID eligibility belong to the same resolved
        # policy. Workloads with the same policy reuse the device materials.
        if self._runtime_uuid_values_allowed is None:
            self._runtime_uuid_values_allowed = (
                self._resolve_resource_injection_policy() != "kdp"
            )
        return self._runtime_uuid_values_allowed

    @property
    def allowed_mig_devices(self) -> bool:
        # On Kubernetes a partitioner (e.g. the GPUStack Operator's device
        # manager) owns MIG: it creates and destroys the instances on demand,
        # so the card is the item to hold on to, and a pod asks for a slice of
        # it by resource rather than by addressing an instance that may not
        # outlive the request.
        return False

    def _prepare_mirrored_deployment(self):
        """
        Prepare for mirrored deployment.

        """
        # Get the first node name of the cluster if not configured.
        # Required list permission on Kubernetes Node resources.
        if not self._node_name:
            self._node_name = self._get_default_node_name()

        # Create image pull secrets if default registry credentials are set.
        if not self._image_pull_secret and (
            envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_USERNAME
            and envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_PASSWORD
        ):
            registry = (
                envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY
                or "index.docker.io"
            )
            self._image_pull_secret = self._apply_image_pull_secret(
                registry=f"https://{registry}/v1/",
                username=envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_USERNAME,
                password=envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY_PASSWORD,
            )

        # Prepare mirrored deployment if enabled.
        if self._mutate_create_pod:
            return
        self._mutate_create_pod = lambda o: o

        # Retrieve self-pod info.
        try:
            self_pod = self._find_self_pod()
            if not self_pod:
                return
        except kubernetes.client.exceptions.ApiException:
            logger.exception(
                "Mirrored deployment enabled, but failed to get self Pod, skipping",
            )
            return

        self_pod_name = self_pod.metadata.name
        self_pod_namespace = self_pod.metadata.namespace

        # Retrieve self-container
        ## - Get the first Container, or the Container named "default" if exists.
        self_container = next(
            (c for c in self_pod.spec.containers if c.name == "default"),
            None,
        )
        if not self_container:
            self_container = self_pod.spec.containers[0]
            logger.warning(
                "Mirrored deployment enabled, but no Container named 'default' found, using the first Container instead",
            )
        logger.info(
            "Mirrored deployment enabled, using self Container %s of self Pod %s/%s for options mirroring",
            self_container.name,
            self_pod_namespace,
            self_pod_name,
        )

        core_api = kubernetes.client.CoreV1Api(self._client)

        # Preprocess mirrored deployment options.
        in_same_namespace = (
            self_pod_namespace == envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE
        )
        ## - Pod runtime class name
        mirrored_runtime_class_name: str = self_pod.spec.runtime_class_name or ""
        ## - Pod image pull secrets
        mirrored_image_pull_secrets: list[kubernetes.client.V1LocalObjectReference] = (
            self_pod.spec.image_pull_secrets
        )
        if self._image_pull_secret:
            # Use created image pull secret if exists.
            mirrored_image_pull_secrets = []
        ## - Container envs
        mirrored_envs: list[kubernetes.client.V1EnvVar] = [
            # Filter out gpustack-internal envs and cross-namespace secret/envref envs.
            e
            for e in self_container.env or []
            if (
                not e.name.startswith("GPUSTACK_")
                and (not e.value_from or in_same_namespace)
            )
        ]
        if igs := envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_ENVIRONMENTS:
            mirrored_envs = [
                # Filter out ignored envs.
                e
                for e in mirrored_envs
                if e.name not in igs
            ]
        ## - Container volume mounts
        mirrored_volume_mounts: list[kubernetes.client.V1VolumeMount] = [
            # Always filter out host-root mounts.
            m
            for m in (self_container.volume_mounts or [])
            if not is_host_root_mount_path(m.mount_path)
        ]
        if igs := envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_VOLUMES:
            mirrored_volume_mounts = [
                # Filter out ignored volume mounts.
                m
                for m in mirrored_volume_mounts
                if m.mount_path not in igs
            ]
        ## - Container volume devices
        mirrored_volume_devices: list[kubernetes.client.V1VolumeDevice] = (
            self_container.volume_devices or []
        )
        if igs := envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT_IGNORE_VOLUMES:
            mirrored_volume_devices = [
                # Filter out ignored volume mounts.
                d
                for d in mirrored_volume_devices
                if d.device_path not in igs
            ]
        ## - Pod volumes
        mirrored_volume_mounts_names = {m.name for m in mirrored_volume_mounts}
        mirrored_volume_devices_names = {d.name for d in mirrored_volume_devices}
        mirrored_volumes: list[kubernetes.client.V1Volume] = []
        # Filter out volumes not used by mirrored volume mounts or devices.
        for v in self_pod.spec.volumes or []:
            if (
                v.name not in mirrored_volume_mounts_names
                and v.name not in mirrored_volume_devices_names
            ):
                continue
            # Skip downwardAPI/projected volumes
            if v.downward_api or v.projected:
                mirrored_volume_mounts_names.discard(v.name)
                mirrored_volume_devices_names.discard(v.name)
                continue
            # Skip configMap/secret/PVC volumes if not in same namespace
            if (
                v.config_map or v.secret or v.persistent_volume_claim
            ) and not in_same_namespace:
                mirrored_volume_mounts_names.discard(v.name)
                mirrored_volume_devices_names.discard(v.name)
                continue
            # Skip PVCs with RWO or RWOP access modes
            if v.persistent_volume_claim:
                pvc = core_api.read_namespaced_persistent_volume_claim(
                    name=v.persistent_volume_claim.claim_name,
                    namespace=self_pod_namespace,
                )
                if "ReadWriteOncePod" in pvc.spec.access_modes or []:
                    mirrored_volume_mounts_names.discard(v.name)
                    mirrored_volume_devices_names.discard(v.name)
                    continue
            mirrored_volumes.append(v)
        ## - Correct Container volume mounts and volume devices without corresponding volumes.
        mirrored_volume_mounts = [
            m for m in mirrored_volume_mounts if m.name in mirrored_volume_mounts_names
        ]
        mirrored_volume_devices = [
            d
            for d in mirrored_volume_devices
            if d.name in mirrored_volume_devices_names
        ]

        # Construct mutation function.
        def mutate_create_pod(
            pod: kubernetes.client.V1Pod,
        ) -> kubernetes.client.V1Pod:
            if mirrored_runtime_class_name and not pod.spec.runtime_class_name:
                pod.spec.runtime_class_name = mirrored_runtime_class_name

            if mirrored_image_pull_secrets:
                pod.spec.image_pull_secrets = pod.spec.image_pull_secrets or []
                p_image_pull_secrets_names = {
                    # Map existing image pull secret names.
                    ips.name
                    for ips in pod.spec.image_pull_secrets
                }
                for ips in mirrored_image_pull_secrets:
                    if ips.name not in p_image_pull_secrets_names:
                        pod.spec.image_pull_secrets.append(ips)
                        p_image_pull_secrets_names.add(ips.name)

            if mirrored_envs:
                for ci in pod.spec.containers:
                    c_env_names = {ei.name for ei in ci.env or []}
                    for ei in mirrored_envs:
                        if ei.name not in c_env_names:
                            ci.env.append(ei)

            if mirrored_volume_mounts or mirrored_volume_devices:
                for ci in pod.spec.containers:
                    ci.volume_mounts = ci.volume_mounts or []
                    c_volume_mount_names = {
                        # Map existing volume mount names.
                        mi.name
                        for mi in ci.volume_mounts
                    }
                    c_volume_mount_paths = {
                        # Map existing volume mount paths.
                        mi.mount_path
                        for mi in ci.volume_mounts
                    }
                    # Append volume mounts if not exists.
                    for mi in mirrored_volume_mounts:
                        if (
                            mi.name not in c_volume_mount_names
                            and mi.mount_path not in c_volume_mount_paths
                        ):
                            ci.volume_mounts.append(mi)
                            c_volume_mount_names.add(mi.name)
                            c_volume_mount_paths.add(mi.mount_path)
                    ci.volume_devices = ci.volume_devices or []
                    # Append volume devices if not exists.
                    c_volume_device_names = {
                        # Map existing volume device names.
                        di.name
                        for di in ci.volume_devices
                    }
                    c_volume_device_paths = {
                        # Map existing volume device paths.
                        di.device_path
                        for di in ci.volume_devices
                    }
                    for di in mirrored_volume_devices:
                        if (
                            di.name not in c_volume_device_names
                            and di.device_path not in c_volume_device_paths
                        ):
                            ci.volume_devices.append(di)
                            c_volume_device_names.add(di.name)
                            c_volume_device_paths.add(di.device_path)

            if mirrored_volumes:
                pod.spec.volumes = pod.spec.volumes or []
                p_volume_names = {
                    # Map existing volume names.
                    vi.name
                    for vi in pod.spec.volumes
                }
                for vi in mirrored_volumes:
                    if vi.name not in p_volume_names:
                        pod.spec.volumes.append(vi)
                        p_volume_names.add(vi.name)

            return pod

        self._mutate_create_pod = mutate_create_pod

    def _find_self_pod(self) -> kubernetes.client.V1Pod | None:
        """
        Find the self Pod in the cluster.

        Returns:
            The self Pod object if found, None otherwise.

        Raises:
            If failed to find itself.

        """
        if not envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_DEPLOYMENT:
            logger.debug("Mirrored deployment disabled")
            return None

        # Get Pod name or hostname.
        self_pod_name = envs.GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME
        if not self_pod_name:
            msg = "Please use env `GPUSTACK_RUNTIME_DEPLOY_MIRRORED_NAME` to specify the exact Pod name"
            raise kubernetes.client.exceptions.ApiException(
                status=404,
                reason=msg,
            )

        # Get Pod namespace, default to "default" if not found.
        try:
            self_pod_namespace_f = Path(
                "/var/run/secrets/kubernetes.io/serviceaccount/namespace",
            )
            self_pod_namespace = self_pod_namespace_f.read_text(
                encoding="utf-8",
            ).strip()
        except (FileNotFoundError, OSError):
            self_pod_namespace = "default"
            logger.warning(
                "Mirrored deployment enabled, but no Pod namespace found, using 'default' instead",
            )

        core_api = kubernetes.client.CoreV1Api(self._client)

        return core_api.read_namespaced_pod(
            name=self_pod_name,
            namespace=self_pod_namespace,
        )

    @_supported
    def _create(self, workload: WorkloadPlan):
        """
        Deploy a Kubernetes workload.

        Args:
            workload:
                The workload to deploy.

        Raises:
            TypeError:
                If the Docker workload type is invalid.
            ValueError:
                If the Kubernetes workload fails to validate.
            UnsupportedError:
                If Kubernetes is not supported in the current environment.
            OperationError:
                If the Kubernetes workload fails to deploy.

        """
        if not isinstance(workload, KubernetesWorkloadPlan | WorkloadPlan):
            msg = f"Invalid workload plan type: {type(workload)}"
            raise TypeError(msg)

        if not isinstance(workload, KubernetesWorkloadPlan):
            workload = KubernetesWorkloadPlan(**workload.__dict__)
        workload.validate_and_default()

        # Node selection and mirrored options belong to the registered deployer,
        # including the node used by later workload listing operations.
        with self._deployment_lock:
            self._prepare_mirrored_deployment()
            deployer: KubernetesDeployer = copy(self)

        # Each workload resolves its policy independently while sharing cached
        # device materials only with workloads using the same policy.
        deployer._materials = None
        deployer._probed_node_allocatable = _UNPROBED
        deployer._resource_injection_policy = get_resource_injection_policy(
            deployer._get_probed_node_allocatable,
            policy=workload.resource_injection_policy,
        )
        deployer._runtime_uuid_values_allowed = (
            deployer._resource_injection_policy != "kdp"
        )
        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("Creating workload:\n%s", workload.to_yaml())

        # Create ephemeral file if needed,
        # (container index, configured path): <actual ConfigMap name>
        ephemeral_filename_mapping: dict[tuple[int, str], str] = (
            deployer._create_ephemeral_configmaps(workload)
        )

        # Create Service if needed.
        deployer._create_service(workload)

        # Create Pod.
        deployer._create_pod(
            workload,
            ephemeral_filename_mapping,
        )

    @_supported
    def _get(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
    ) -> WorkloadStatus | None:
        """
        Get the status of a Kubernetes workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.

        Returns:
            The status if found, None otherwise.

        Raises:
            UnsupportedError:
                If Kubernetes is not supported in the current environment.
            OperationError:
                If the Kubernetes workload fails to get.

        """
        namespace = namespace or envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE

        list_options = {
            "label_selector": f"{_LABEL_WORKLOAD}={name}",
            "resource_version": _get_quorum_read_resource_version(),
        }

        core_api = kubernetes.client.CoreV1Api(self._client)

        try:
            k_pods = core_api.list_namespaced_pod(
                namespace=namespace,
                **list_options,
            )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to get deployment of workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        if len(k_pods.items) > 1:
            namespaced_names = [
                f"{d.metadata.namespace}/{d.metadata.name}" for d in k_pods.items
            ]
            logger.warning(
                "Multiple pods found for workload %s: %s",
                name,
                namespaced_names,
            )

        if not k_pods.items:
            return None

        k_pod = k_pods.items[0]
        return KubernetesWorkloadStatus(
            name=name,
            k_pod=k_pod,
            core_api=core_api,
        )

    @_supported
    def _delete(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
        grace_period_seconds: int | None = None,
    ) -> WorkloadStatus | None:
        """
        Delete a Kubernetes workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            grace_period_seconds:
                Duration in seconds the workload needs to terminate gracefully,
                which overrides the one declared by the workload plan.

        Returns:
            The status if found, None otherwise.

        Raises:
            UnsupportedError:
                If Kubernetes is not supported in the current environment.
            OperationError:
                If the Kubernetes workload fails to delete.

        """
        namespace = namespace or envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE

        # Check if the workload exists.
        workload = self.get(name=name, namespace=namespace)
        if not workload:
            return None

        resource_version = _get_quorum_read_resource_version()
        label_selector = f"{_LABEL_WORKLOAD}={name}"
        propagation_policy = envs.GPUSTACK_RUNTIME_KUBERNETES_DELETE_PROPAGATION_POLICY

        core_api = kubernetes.client.CoreV1Api(self._client)

        # Remove all Pods with the workload label.
        try:
            core_api.delete_collection_namespaced_pod(
                namespace=namespace,
                label_selector=label_selector,
                propagation_policy=propagation_policy,
                grace_period_seconds=grace_period_seconds,
            )
        except kubernetes.client.exceptions.ApiException as e:
            if e.status != 405:
                msg = f"Failed to delete pod of workload {name}{_detail_api_call_error(e)}"
                raise OperationError(msg) from e
            try:
                pods = core_api.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=label_selector,
                    resource_version=resource_version,
                )
                for pod in pods.items or []:
                    core_api.delete_namespaced_pod(
                        name=pod.metadata.name,
                        namespace=namespace,
                        propagation_policy=propagation_policy,
                        grace_period_seconds=grace_period_seconds,
                    )
            except Exception as e2:
                msg = f"Failed to delete pod of workload {name}{_detail_api_call_error(e2)}"
                raise OperationError(msg) from e2
        # NB(thxCode): Deleting a workload always fails with an OperationError,
        # so the transport errors underneath the API errors do not escape either.
        except Exception as e:
            msg = f"Failed to delete pod of workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        # Remove all Services with the workload label.
        try:
            core_api.delete_collection_namespaced_service(
                namespace=namespace,
                label_selector=label_selector,
                propagation_policy=propagation_policy,
            )
        except kubernetes.client.exceptions.ApiException as e:
            # If method not allowed(405),
            # list services with the label and delete them one by one.
            if e.status != 405:
                msg = f"Failed to delete service of workload {name}{_detail_api_call_error(e)}"
                raise OperationError(msg) from e
            try:
                services = core_api.list_namespaced_service(
                    namespace=namespace,
                    label_selector=label_selector,
                    resource_version=resource_version,
                )
                for svc in services.items or []:
                    core_api.delete_namespaced_service(
                        name=svc.metadata.name,
                        namespace=namespace,
                        propagation_policy=propagation_policy,
                    )
            except Exception as e2:
                msg = f"Failed to delete service of workload {name}{_detail_api_call_error(e2)}"
                raise OperationError(msg) from e2
        # NB(thxCode): Deleting a workload always fails with an OperationError,
        # so the transport errors underneath the API errors do not escape either.
        except Exception as e:
            msg = f"Failed to delete service of workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        # Remove all ConfigMaps with the workload label.
        try:
            core_api.delete_collection_namespaced_config_map(
                namespace=namespace,
                label_selector=label_selector,
                propagation_policy=propagation_policy,
            )
        except kubernetes.client.exceptions.ApiException as e:
            if e.status != 405:
                msg = f"Failed to delete configmap of workload {name}{_detail_api_call_error(e)}"
                raise OperationError(msg) from e
            try:
                configmaps = core_api.list_namespaced_config_map(
                    namespace=namespace,
                    label_selector=label_selector,
                    resource_version=resource_version,
                )
                for cm in configmaps.items or []:
                    core_api.delete_namespaced_config_map(
                        name=cm.metadata.name,
                        namespace=namespace,
                        propagation_policy=propagation_policy,
                    )
            except Exception as e2:
                msg = f"Failed to delete configmap of workload {name}{_detail_api_call_error(e2)}"
                raise OperationError(msg) from e2
        # NB(thxCode): Deleting a workload always fails with an OperationError,
        # so the transport errors underneath the API errors do not escape either.
        except Exception as e:
            msg = f"Failed to delete configmap of workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return workload

    @_supported
    def _list(
        self,
        namespace: WorkloadNamespace | None = None,
        labels: dict[str, str] | None = None,
    ) -> list[WorkloadStatus]:
        """
        List all Kubernetes workloads.

        Args:
            namespace:
                The namespace of the workloads.
            labels:
                Labels to filter the workloads.

        Returns:
            A list of workload statuses.

        Raises:
            UnsupportedError:
                If Kubernetes is not supported in the current environment.
            OperationError:
                If the Kubernetes workloads fail to list.

        """
        namespace = namespace or envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE

        list_options = {
            "label_selector": ",".join(
                [
                    *[
                        f"{k}={v}"
                        for k, v in (labels or {}).items()
                        if k != _LABEL_WORKLOAD
                    ],
                    _LABEL_WORKLOAD,
                ],
            ),
            "resource_version": _get_quorum_read_resource_version(),
        }

        core_api = kubernetes.client.CoreV1Api(self._client)

        try:
            k_pods = core_api.list_namespaced_pod(
                namespace=namespace,
                **list_options,
            )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to list workloads' deployments{_detail_api_call_error(e)}"
            raise OperationError(msg) from e

        return [
            KubernetesWorkloadStatus(
                name=k_pod.metadata.labels[_LABEL_WORKLOAD],
                k_pod=k_pod,
                core_api=core_api,
            )
            for k_pod in k_pods.items or []
            if (
                k_pod.metadata.labels
                and _LABEL_WORKLOAD in k_pod.metadata.labels
                and k_pod.spec.node_name == self._node_name
            )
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
        Get logs of a Kubernetes workload or a specific container.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            token:
                The operation token to identify the container.
            timestamps:
                Whether to include timestamps in the logs.
            tail:
                Number of lines from the end of the logs to retrieve.
            since:
                Show logs since the given epoch in seconds.
            follow:
                Whether to stream the logs.

        Returns:
            The logs as a byte string, a string or a generator yielding byte strings or strings if follow is True.

        Raises:
            UnsupportedError:
                If Kubernetes is not supported in the current environment.
            OperationError:
                If the Kubernetes workload logs fail to retrieve.

        """
        namespace = namespace or envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE

        workload = self.get(name=name, namespace=namespace)
        if not workload:
            msg = f"Workload {name} not found"
            raise OperationError(msg)

        k_pod = getattr(workload, "_k_pod", kubernetes.client.V1Pod())
        container = next(
            (
                c
                for ci, c in enumerate(k_pod.spec.containers)
                if (c.name == token if token else ci == 0)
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
            "tail_lines": tail if tail is not None and tail >= 0 else None,
            "since_seconds": to_since_seconds(since),
            "follow": follow,
            "_preload_content": not follow,
        }

        core_api = kubernetes.client.CoreV1Api(self._client)

        try:
            output = core_api.read_namespaced_pod_log(
                namespace=k_pod.metadata.namespace,
                name=k_pod.metadata.name,
                container=container.name,
                **logs_options,
            )
        except kubernetes.client.exceptions.ApiException as e:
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
        Execute a command in a Kubernetes workload or a specific container.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.
            token:
                The operation token to identify the container.
            detach:
                Whether to run the command in detached mode.
            command:
                The command to execute.
            args:
                The arguments to pass to the command.

        Returns:
            If detach is False, return a WorkloadExecStream.
            otherwise, return the output of the command as a byte string or string.

        Raises:
            UnsupportedError:
                If Kubernetes is not supported in the current environment.
            OperationError:
                If the Kubernetes workload exec fails.

        """
        namespace = namespace or envs.GPUSTACK_RUNTIME_KUBERNETES_NAMESPACE

        workload = self.get(name=name, namespace=namespace)
        if not workload:
            msg = f"Workload {name} not found"
            raise OperationError(msg)

        k_pod = getattr(workload, "_k_pod", kubernetes.client.V1Pod())
        container = next(
            (
                c
                for ci, c in enumerate(k_pod.spec.containers)
                if (c.name == token if token else ci == 0)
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
            "tty": attach,
            "command": [*command, *(args or [])] if command else ["/bin/sh"],
            "_preload_content": not attach,
        }

        core_api = kubernetes.client.CoreV1Api(self._client)

        try:
            result = kubernetes.stream.stream(
                core_api.connect_get_namespaced_pod_exec,
                namespace=k_pod.metadata.namespace,
                name=k_pod.metadata.name,
                container=container.name,
                **exec_options,
            )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to exec command in container {container.name} of workload {name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            if not attach:
                return result
            return KubernetesWorkloadExecStream(result)

    @_supported
    def _inspect(
        self,
        name: WorkloadName,
        namespace: WorkloadNamespace | None = None,
    ) -> str | None:
        """
        Inspect a Kubernetes workload.

        Args:
            name:
                The name of the workload.
            namespace:
                The namespace of the workload.

        Returns:
            The inspection result as a YAML string if found, None otherwise.

        Raises:
            UnsupportedError:
                If Kubernetes is not supported in the current environment.
            OperationError:
                If the Kubernetes workload fails to inspect.

        """
        workload = self._get(name=name, namespace=namespace)
        if not workload:
            return None

        k_pod = getattr(workload, "_k_pod", None)
        if not k_pod:
            return None

        # Remove managed fields to reduce output size
        k_pod.metadata.managed_fields = None
        # Mask sensitive environment variables
        for c in k_pod.spec.containers:
            for env in c.env or []:
                if sensitive_env_var(env.name):
                    env.value = "******"

        return safe_yaml(k_pod, indent=2, sort_keys=False)

    def _find_self_pod_for_endoscopy(self) -> kubernetes.client.V1Pod:
        """
        Find the self Pod for endoscopy.
        Only works in mirrored deployment mode.

        Returns:
            The self Pod object.

        Raises:
            UnsupportedError:
                If endoscopy is not supported in the current environment.

        """
        try:
            self_pod = self._find_self_pod()
        except kubernetes.client.exceptions.ApiException as e:
            msg = "Endoscopy is not supported in the current environment: Mirrored deployment enabled, but failed to get self Pod"
            raise UnsupportedError(msg) from e
        except Exception as e:
            msg = "Endoscopy is not supported in the current environment: Failed to get self Pod"
            raise UnsupportedError(msg) from e

        if not self_pod:
            msg = "Endoscopy is not supported in the current environment: Mirrored deployment disabled"
            raise UnsupportedError(msg)
        return self_pod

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
        self_pod = self._find_self_pod_for_endoscopy()

        logs_options = {
            "timestamps": timestamps,
            "tail_lines": tail if tail is not None and tail >= 0 else None,
            "since_seconds": to_since_seconds(since),
            "follow": follow,
            "_preload_content": not follow,
        }

        self_pod_name = self_pod.metadata.name
        self_pod_namespace = self_pod.metadata.namespace

        core_api = kubernetes.client.CoreV1Api(self._client)

        try:
            output = core_api.read_namespaced_pod_log(
                namespace=self_pod_namespace,
                name=self_pod_name,
                **logs_options,
            )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to fetch logs for self Pod {self_pod_namespace}/{self_pod_name}{_detail_api_call_error(e)}"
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
        self_pod = self._find_self_pod_for_endoscopy()

        attach = not detach or not command
        exec_options = {
            "stdout": True,
            "stderr": True,
            "stdin": attach,
            "tty": attach,
            "command": [*command, *(args or [])] if command else ["/bin/sh"],
            "_preload_content": not attach,
        }

        self_pod_name = self_pod.metadata.name
        self_pod_namespace = self_pod.metadata.namespace

        core_api = kubernetes.client.CoreV1Api(self._client)

        try:
            result = kubernetes.stream.stream(
                core_api.connect_get_namespaced_pod_exec,
                namespace=self_pod_namespace,
                name=self_pod_name,
                **exec_options,
            )
        except kubernetes.client.exceptions.ApiException as e:
            msg = f"Failed to exec command in self Pod {self_pod_namespace}/{self_pod_name}{_detail_api_call_error(e)}"
            raise OperationError(msg) from e
        else:
            if not attach:
                return result
            return KubernetesWorkloadExecStream(result)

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
        self_pod = self._find_self_pod_for_endoscopy()

        # Remove managed fields to reduce output size
        self_pod.metadata.managed_fields = None
        # Mask sensitive environment variables
        for c in self_pod.spec.containers:
            for env in c.env or []:
                if sensitive_env_var(env.name):
                    env.value = "******"

        return safe_yaml(self_pod, indent=2, sort_keys=False)


def equal_config_maps(
    a: kubernetes.client.V1ConfigMap,
    b: kubernetes.client.V1ConfigMap,
) -> bool:
    """
    Compare two Kubernetes ConfigMap specs for equality, ignoring certain fields.

    Args:
        a:
            The first ConfigMap spec.
        b:
            The second ConfigMap spec.

    Returns:
        True if the ConfigMap specs are equal, False otherwise.

    """
    return (a.data or {}) == (b.data or {})


def equal_secrets(
    a: kubernetes.client.V1Secret,
    b: kubernetes.client.V1Secret,
) -> bool:
    """
    Compare two Kubernetes Secret specs for equality, ignoring certain fields.

    Args:
        a:
            The first Secret spec.
        b:
            The second Secret spec.

    Returns:
        True if the Secret specs are equal, False otherwise.

    """
    return (a.data or {}) == (b.data or {})


def equal_services(
    a: kubernetes.client.V1Service,
    b: kubernetes.client.V1Service,
) -> bool:
    """
    Compare two Kubernetes Service specs for equality, ignoring certain fields.

    Args:
        a:
            The first Service spec.
        b:
            The second Service spec.

    Returns:
        True if the Service specs are equal, False otherwise.

    """
    aspec = a.spec
    bspec = b.spec
    if (aspec.selector or {}) != (bspec.selector or {}):
        return False
    if aspec.type != bspec.type:
        return False
    return (aspec.ports or []) == (bspec.ports or [])


_RE_QUANTITY_NUMBER = re.compile(
    r"^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?$",
)
"""
Regex for the number a Kubernetes resource quantity carries,
which accepts ASCII digits only.
"""

_QUANTITY_SUFFIXES: dict[str, Decimal] = {
    "Ki": Decimal(2) ** 10,
    "Mi": Decimal(2) ** 20,
    "Gi": Decimal(2) ** 30,
    "Ti": Decimal(2) ** 40,
    "Pi": Decimal(2) ** 50,
    "Ei": Decimal(2) ** 60,
    "n": Decimal(10) ** -9,
    "u": Decimal(10) ** -6,
    "m": Decimal(10) ** -3,
    "k": Decimal(10) ** 3,
    "M": Decimal(10) ** 6,
    "G": Decimal(10) ** 9,
    "T": Decimal(10) ** 12,
    "P": Decimal(10) ** 15,
    "E": Decimal(10) ** 18,
}
"""
Multipliers of the suffixes a Kubernetes resource quantity may carry.
"""


def _parse_quantity(value: float | str) -> Decimal | str:
    """
    Parse a Kubernetes resource quantity into the number it denotes,
    so the spellings the API server rewrites, e.g. "1.5Gi" into "1536Mi"
    or 0.5 into "500m", still compare equal to what was requested.

    Args:
        value:
            The resource quantity to parse.

    Returns:
        The number the quantity denotes,
        or the value itself if it does not spell one.

    """
    text = str(value)

    number, multiplier = text, Decimal(1)
    for suffix, suffix_multiplier in _QUANTITY_SUFFIXES.items():
        if text.endswith(suffix):
            number, multiplier = text[: -len(suffix)], suffix_multiplier
            break

    # NB(thxCode): Decimal is more permissive than Kubernetes, which accepts
    # ASCII digits only, so an underscore separated or full-width spelling
    # would otherwise read as the plain one
    # and let an invalid declaration pass as an unchanged one.
    if not _RE_QUANTITY_NUMBER.match(number):
        return text

    return Decimal(number) * multiplier


def _parse_non_negative_int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    parsed = _parse_quantity(value)
    if not isinstance(parsed, Decimal) or parsed <= 0:
        return 0
    return int(parsed)


def _has_rdma_resource(resources: Mapping[str, Any]) -> bool:
    return any(
        key == _RDMA_RESOURCE_KEY or key.startswith(f"{_RDMA_RESOURCE_KEY}.")
        for key in resources
    )


def _resolve_rdma_shared_count(allocatable: Mapping[str, Any] | None) -> int:
    """
    Resolve how many shared RDMA tokens to request for a Pod on a node.

    Each eligible whole-function HCA is advertised once under
    ``device.gpustack.ai/rdma`` and 64 times under
    ``device.gpustack.ai/rdma.shared``. Requesting one share per HCA exposes
    every eligible RDMA endpoint on the node while keeping the devices
    shareable across concurrent workloads.

    Returns 0 when the node does not advertise shared RDMA resources.
    """
    if not allocatable:
        return 0
    shared_cap = _parse_non_negative_int(allocatable.get(_RDMA_SHARED_RESOURCE_KEY))
    if shared_cap <= 0:
        return 0
    exclusive_cap = _parse_non_negative_int(allocatable.get(_RDMA_RESOURCE_KEY))
    count = (
        exclusive_cap
        if exclusive_cap > 0
        else max(1, shared_cap // _RDMA_SHARES_PER_DEVICE)
    )
    return min(count, shared_cap)


def _container_resources(
    container: kubernetes.client.V1Container,
) -> dict:
    """
    Return the resources the given Container spec requests as numbers,
    dropping the empty entries the API server fills in,
    which an unset resources declaration does not carry.

    """
    if container.resources is None:
        return {}
    return {
        kind: (
            {k: _parse_quantity(v) for k, v in values.items()}
            if isinstance(values, dict)
            else values
        )
        for kind, values in container.resources.to_dict().items()
        if values
    }


def equal_containers(
    a: kubernetes.client.V1Container,
    b: kubernetes.client.V1Container,
) -> bool:
    """
    Compare two Kubernetes Container specs for equality, ignoring certain fields.

    Args:
        a:
            The first Container spec.
        b:
            The second Container spec.

    Returns:
        True if the Container specs are equal, False otherwise.

    """
    if a.name != b.name:
        return False
    if a.restart_policy != b.restart_policy:
        return False
    if a.image != b.image:
        return False
    if (a.command or []) != (b.command or []):
        return False
    if (a.args or []) != (b.args or []):
        return False
    if (a.working_dir or "") != (b.working_dir or ""):
        return False
    if (a.ports or []) != (b.ports or []):
        return False
    if _container_resources(a) != _container_resources(b):
        return False
    if (a.volume_mounts or []) != (b.volume_mounts or []):
        return False
    if (a.volume_devices or []) != (b.volume_devices or []):
        return False
    if (a.liveness_probe or {}) != (b.liveness_probe or {}):
        return False
    if (a.readiness_probe or {}) != (b.readiness_probe or {}):
        return False
    if (a.security_context or {}) != (b.security_context or {}):
        return False
    if len(a.env or []) != len(b.env or []):
        return False
    aenv = {e.name: e.value for e in a.env or []}
    benv = {e.name: e.value for e in b.env or []}
    return all(not (k not in benv or benv[k] != v) for k, v in aenv.items())


def _wait_for_pod_deletion(
    core_api: kubernetes.client.CoreV1Api,
    pod: kubernetes.client.V1Pod,
    namespace: str,
) -> None:
    """Wait for the observed Pod to disappear before creating its replacement."""
    name = pod.metadata.name
    uid = pod.metadata.uid
    grace = _pod_termination_grace_period_seconds(pod.spec)
    deadline = time.monotonic() + grace + 120
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            msg = f"Timed out waiting for pod {namespace}/{name} to be deleted"
            raise OperationError(msg)
        try:
            current = core_api.read_namespaced_pod(
                name=name,
                namespace=namespace,
                _request_timeout=min(remaining, 10),
            )
        except kubernetes.client.exceptions.ApiException as e:
            if e.status == 404:
                return
            raise
        if current.metadata.uid != uid:
            msg = f"Pod {namespace}/{name} was replaced while waiting for deletion"
            raise OperationError(msg)
        time.sleep(min(1, max(0, deadline - time.monotonic())))


def _pod_termination_grace_period_seconds(
    spec: kubernetes.client.V1PodSpec,
) -> int:
    """
    Return the termination grace period the given Pod spec settles on,
    which is the API server default when the spec leaves it unset.

    """
    if spec.termination_grace_period_seconds is None:
        return DEFAULT_TERMINATION_GRACE_PERIOD_SECONDS
    return spec.termination_grace_period_seconds


def equal_pods(
    a: kubernetes.client.V1Pod,
    b: kubernetes.client.V1Pod,
) -> bool:
    """
    Compare two Kubernetes Pod specs for equality, ignoring certain fields.

    Args:
        a:
            The first Pod spec.
        b:
            The second Pod spec.

    Returns:
        True if the Pod specs are equal, False otherwise.

    """
    aspec = a.spec
    bspec = b.spec
    if len(aspec.init_containers or []) != len(bspec.init_containers or []):
        return False
    for ac, bc in zip(
        aspec.init_containers or [],
        bspec.init_containers or [],
        strict=False,
    ):
        if not equal_containers(ac, bc):
            return False
    if aspec.runtime_class_name != bspec.runtime_class_name:
        return False
    # NB(thxCode): The API server drops the disabled toggles instead of
    # echoing them back, so compare what they settle on, not what they carry.
    if bool(aspec.host_network) != bool(bspec.host_network):
        return False
    if bool(aspec.host_ipc) != bool(bspec.host_ipc):
        return False
    if bool(aspec.host_pid) != bool(bspec.host_pid):
        return False
    if bool(aspec.share_process_namespace) != bool(bspec.share_process_namespace):
        return False
    if (aspec.restart_policy or "Always") != (bspec.restart_policy or "Always"):
        return False
    if _pod_termination_grace_period_seconds(
        aspec,
    ) != _pod_termination_grace_period_seconds(bspec):
        return False
    if aspec.node_name and bspec.node_name and aspec.node_name != bspec.node_name:
        return False
    if (aspec.volumes or []) != (bspec.volumes or []):
        return False
    if (aspec.security_context or {}) != (bspec.security_context or {}):
        return False
    if len(aspec.containers or []) != len(bspec.containers or []):
        return False
    for ac, bc in zip(
        aspec.containers or [],
        bspec.containers or [],
        strict=False,
    ):
        if not equal_containers(ac, bc):
            return False

    return True


@contextlib.contextmanager
def watch(func, *args, **kwargs):
    w: kubernetes.watch.Watch | None = None
    try:
        w = kubernetes.watch.Watch()
        yield w.stream(func, *args, **kwargs)
    finally:
        if w:
            w.stop()


class KubernetesWorkloadExecStream(WorkloadExecStream):
    """
    A WorkloadExecStream implementation for Kubernetes exec streams.
    """

    _ws: kubernetes.stream.ws_client.WSClient | None = None

    def __init__(self, ws: kubernetes.stream.ws_client.WSClient):
        super().__init__()
        self._ws = ws
        self._ws.run_forever(timeout=1)
        self._ws.write_stdin(b" \b")

    @property
    def closed(self) -> bool:
        return not (self._ws and self._ws.is_open())

    def fileno(self) -> int:
        return self._ws.sock.fileno()

    def recv(self, size=-1) -> bytes | None:
        return self.read(size)

    def send(self, data: bytes) -> int:
        return self.write(data)

    def read(self, *_) -> bytes | None:
        if self.closed:
            return None
        self._ws.update(timeout=1)
        return self._ws.read_all().encode("utf-8", errors="replace")

    def write(self, data: bytes) -> int:
        if self.closed:
            return 0
        data_len = len(data)
        self._ws.write_stdin(data.decode("utf-8", errors="replace"))
        return data_len

    def close(self):
        if not self.closed:
            return
        self._ws.close()


def _detail_api_call_error(err: Exception) -> str:
    """
    Explain a Kubernetes API error in a concise way,
    if the envs.GPUSTACK_RUNTIME_DEPLOY_API_CALL_ERROR_DETAIL is enabled.

    Args:
        err:
            The Kubernetes API error, or the transport error underneath it.

    Returns:
        A concise explanation of the error.

    """
    if not envs.GPUSTACK_RUNTIME_DEPLOY_API_CALL_ERROR_DETAIL:
        return ""

    if not isinstance(err, kubernetes.client.exceptions.ApiException):
        return f": {err}"

    msg = ": Kubernetes Error"
    if err.reason:
        msg += f": {err.reason}"
    elif err.body:
        msg += f": {err.body}"
    else:
        msg += f": status code {err.status}"

    return msg


def _get_quorum_read_resource_version() -> str | None:
    """
    Get the resource version for quorum read based on environment settings.

    """
    return None if envs.GPUSTACK_RUNTIME_KUBERNETES_QUORUM_READ else "0"
