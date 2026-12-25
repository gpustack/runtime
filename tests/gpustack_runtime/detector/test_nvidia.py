from __future__ import annotations

import ctypes
import dataclasses
from types import SimpleNamespace

import pytest

from gpustack_runtime.detector import (
    Device,
    ManufacturerEnum,
    TopologyDistanceEnum,
    expand_mig_devices,
    nvidia,
)
from gpustack_runtime.detector import pynvml as real_pynvml
from gpustack_runtime.detector.__types__ import DeviceMemoryStatusEnum
from gpustack_runtime.detector.__utils__ import get_utilization
from gpustack_runtime.detector.nvidia import NVIDIADetector

# --------------------------------------------------------------------------- #
# A fake pynvml, built in this module rather than shared: every vendor binding #
# exposes an unrelated API, and this one carries a call log because several    #
# criteria are "issues no metric call", which no return value can prove.      #
# --------------------------------------------------------------------------- #

_MIB = 1 << 20

_USAGE_CALLS = (
    "nvmlGpmQueryDeviceSupport",
    "nvmlGpmSampleGet",
    "nvmlGpmMigSampleGet",
    "nvmlGpmMetricsGet",
    "nvmlDeviceGetUtilizationRates",
    "nvmlDeviceGetTemperature",
    "nvmlDeviceGetPowerUsage",
)
"""
The driver calls only the usage query is allowed to make.
"""


class _NVMLError(Exception):
    """
    The fake binding's error type, standing in for pynvml.NVMLError.
    """

    def __init__(self, msg: str, value: int | None = None):
        super().__init__(msg)
        self.value = value


class _FakeFabricInfo(ctypes.Structure):
    """
    A byref()-able fabric info: the detector takes this struct's address.
    """

    _fields_ = (
        ("state", ctypes.c_uint),
        ("clusterUuid", ctypes.c_ubyte * 16),
        ("cliqueId", ctypes.c_uint),
    )


class _FakeGpmMetrics:
    """
    A GPM metrics request, as the detector fills and reads it.
    """

    def __init__(self):
        self.version = 0
        self.numMetrics = 0
        self.sample1 = None
        self.sample2 = None
        self.metrics = [
            SimpleNamespace(metricId=0, nvmlReturn=0, value=float("nan"))
            for _ in range(4)
        ]


@dataclasses.dataclass
class _FakeMigDevice:
    """
    A MIG device of a MIG-enabled card.
    """

    uuid: str
    gpu_instance_id: int = 0
    compute_instance_id: int = 0
    memory: int = 4864 * _MIB
    memory_used: int = 512 * _MIB
    ecc_errors: int = 0
    aggregate_ecc_errors: int | None = None
    """
    The uncorrected count the aggregate counter reports, or None for the same
    count the volatile counter reports. The two are different registers, so a
    verdict that names the aggregate counter cannot be satisfied by the
    volatile one.
    """
    sm_util: float | None = None
    sm_util_return: int | None = None
    mig_devices: None = None


@dataclasses.dataclass
class _FakeDevice:
    """
    A card, as the fake binding reports it. Every field is a knob a test turns.
    """

    uuid: str = "GPU-0"
    name: str = "NVIDIA L4"
    minor_number: int | None = 0
    bdf: str = "0000:6A:00.0"
    compute_capability: tuple[int, int] = (8, 9)
    cores: int = 7424
    memory: int = 23034 * _MIB
    memory_used: int = 1024 * _MIB
    memory_bus_width: int | None = 192
    ecc_mode: int = 1  # NVML_FEATURE_ENABLED
    ecc_errors: int = 0
    aggregate_ecc_errors: int | None = None
    """
    The uncorrected count the aggregate counter reports, or None for the same
    count the volatile counter reports. The two are different registers, so a
    verdict that names the aggregate counter cannot be satisfied by the
    volatile one.
    """
    query_error_code: int | None = None
    """
    The error code the card's identity query raises, as a card that has fallen
    off the bus does, or None for a card that answers.
    """
    query_error_at: str = "handle"
    """
    The identity query that raises query_error_code: "handle" or "name".
    """
    ecc_counter_error_code: int | None = None
    """
    The error code the ECC counter query raises, or None for a readable one.
    """
    recovery_action: int | None = 0
    reset_status: int | None = 0
    """
    The recovery field values, or None for a field the driver will not answer.
    """
    field_values_error_code: int | None = None
    """
    The error code the field-values query raises, or None for an answered one.
    """
    temperature: int = 47
    power_limit: int = 72_000  # mW
    power_used: int = 30_000  # mW
    cores_utilization: int = 12
    sm_util: float | None = None
    """
    The SM utilization GPM samples, or None for a card not supporting GPM.
    """
    mig_devices: list[_FakeMigDevice] | None = None
    """
    The card's MIG devices, or None for a card with MIG disabled.
    """
    numa: str = ""
    """
    NUMA node string for topology tests.
    """
    nvlink_count: int = 0
    """
    Total NVLink lane count reported by NVML_FI_DEV_NVLINK_LINK_COUNT.
    """
    nvlink_links: dict[int, tuple[int, str | None]] = dataclasses.field(
        default_factory=dict,
    )
    """
    Active NVLink lanes mapped from link index to (remote_device_type, remote_bdf).
    Lanes absent from this dict report inactive (0).
    """
    nvlink_state_error_lanes: set[int] = dataclasses.field(default_factory=set)
    """
    NVLink lane indexes for which nvmlDeviceGetNvLinkState raises NVMLError.
    """


def _raise_query_error(device: _FakeDevice, query: str):
    """
    Raise the card's query error, if it has one for this query.
    """
    if device.query_error_code is not None and device.query_error_at == query:
        msg = f"device query failed at {query}"
        raise _NVMLError(msg, device.query_error_code)


class _FakeNVML:
    """
    A pynvml stand-in exposing only what the NVIDIA detector touches, recording
    every call it receives.
    """

    NVMLError = _NVMLError
    NVML_SUCCESS = 0
    NVML_ERROR_NOT_SUPPORTED = 3
    NVML_ERROR_NO_PERMISSION = 4
    NVML_ERROR_INSUFFICIENT_POWER = 8
    NVML_ERROR_IRQ_ISSUE = 11
    NVML_ERROR_GPU_IS_LOST = 15
    NVML_ERROR_RESET_REQUIRED = 16
    NVML_ERROR_UNKNOWN = 999
    NVML_VALUE_TYPE_DOUBLE = 0
    NVML_VALUE_TYPE_UNSIGNED_INT = 1
    NVML_VALUE_TYPE_UNSIGNED_LONG = 2
    NVML_VALUE_TYPE_UNSIGNED_LONG_LONG = 3
    NVML_VALUE_TYPE_SIGNED_LONG_LONG = 4
    NVML_VALUE_TYPE_SIGNED_INT = 5
    NVML_VALUE_TYPE_UNSIGNED_SHORT = 6
    NVML_FI_DEV_NVLINK_LINK_COUNT = 91
    NVML_FI_DEV_RESET_STATUS = 226
    NVML_FI_DEV_GET_GPU_RECOVERY_ACTION = 230
    NVML_NVLINK_DEVICE_TYPE_GPU = 0
    NVML_NVLINK_DEVICE_TYPE_IBMNPU = 1
    NVML_NVLINK_DEVICE_TYPE_SWITCH = 2
    NVML_NVLINK_DEVICE_TYPE_UNKNOWN = 255
    NVML_TOPOLOGY_INTERNAL = 0
    NVML_TOPOLOGY_SINGLE = 10
    NVML_TOPOLOGY_MULTIPLE = 20
    NVML_TOPOLOGY_HOSTBRIDGE = 30
    NVML_TOPOLOGY_NODE = 40
    NVML_TOPOLOGY_SYSTEM = 50
    NVML_FEATURE_DISABLED = 0
    NVML_FEATURE_ENABLED = 1
    NVML_TEMPERATURE_GPU = 0
    NVML_AFFINITY_SCOPE_NODE = 1
    NVML_DEVICE_MIG_DISABLE = 0
    NVML_DEVICE_MIG_ENABLE = 1
    NVML_MEMORY_ERROR_TYPE_UNCORRECTED = 1
    NVML_VOLATILE_ECC = 0
    NVML_AGGREGATE_ECC = 1
    NVML_MEMORY_LOCATION_DRAM = 2
    NVML_MEMORY_LOCATION_SRAM = 5
    NVML_GPU_INSTANCE_PROFILE_COUNT = 3
    NVML_COMPUTE_INSTANCE_PROFILE_COUNT = 2
    NVML_COMPUTE_INSTANCE_ENGINE_PROFILE_COUNT = 1
    NVML_GPM_METRIC_SM_UTIL = 2
    NVML_GPM_METRICS_GET_VERSION = 1
    NVML_GPU_FABRIC_STATE_COMPLETED = 3

    c_nvmlGpuFabricInfoV_t = _FakeFabricInfo  # noqa: N815
    c_nvmlGpmMetricsGet_t = _FakeGpmMetrics  # noqa: N815

    mig_profile_name = "MIG 1g.5gb"
    mig_profile_memory_mb = 4864
    mig_profile_cores = 14

    def __init__(
        self,
        devices: list[_FakeDevice],
        memory_v2_binding: bool = True,
        memory_v2_driver: bool = True,
        topology_ancestors: dict[tuple[str, str], int] | None = None,
        nvlink_remote_type_supported: bool = True,
        nvlink_remote_pci_supported: bool = True,
    ):
        """
        Args:
            devices:
                The cards the fake driver enumerates.
            memory_v2_binding:
                Whether the binding exposes the packed v2 struct version, as an
                older nvidia-ml-py does not.
            memory_v2_driver:
                Whether the driver answers the v2 memory call.
            topology_ancestors:
                Optional pairwise common ancestor overrides keyed by (uuid_a, uuid_b).
            nvlink_remote_type_supported:
                Whether nvmlDeviceGetNvLinkRemoteDeviceType succeeds.
            nvlink_remote_pci_supported:
                Whether nvmlDeviceGetNvLinkRemotePciInfo succeeds.

        """
        self.devices = list(devices)
        self.calls: list[str] = []
        self.memory_versions: list[int | None] = []
        self.ecc_counter_reads: list[tuple[int, int]] = []
        """
        The counter scope and memory location of every ECC counter read, so a
        test can tell which counter answered.
        """
        self.memory_v2_driver = memory_v2_driver
        self.topology_ancestors = topology_ancestors or {}
        self.nvlink_remote_type_supported = nvlink_remote_type_supported
        self.nvlink_remote_pci_supported = nvlink_remote_pci_supported
        if memory_v2_binding:
            self.nvmlMemory_v2 = 33554472
        self._samples: dict[int, _FakeDevice | _FakeMigDevice | None] = {}
        self.live_samples: set[int] = set()
        self._next_sample_id = 1
        self.free_error_on_call: int | None = None
        self._free_calls = 0
        self.freed_samples: list[int] = []

    # System.

    def nvmlInit(self):  # noqa: N802
        self.calls.append("nvmlInit")

    def nvmlSystemGetDriverVersion(self):  # noqa: N802
        self.calls.append("nvmlSystemGetDriverVersion")
        return "580.65.06"

    def nvmlSystemGetCudaDriverVersion(self):  # noqa: N802
        self.calls.append("nvmlSystemGetCudaDriverVersion")
        return 13000

    def nvmlDeviceGetCount(self):  # noqa: N802
        self.calls.append("nvmlDeviceGetCount")
        return len(self.devices)

    def nvmlDeviceGetHandleByIndex(self, index):  # noqa: N802
        self.calls.append("nvmlDeviceGetHandleByIndex")
        device = self.devices[index]
        _raise_query_error(device, "handle")
        return device

    def nvmlDeviceGetHandleByUUID(self, uuid):  # noqa: N802
        self.calls.append("nvmlDeviceGetHandleByUUID")
        for device in self.devices:
            if device.uuid == uuid:
                return device
        msg = f"device uuid not found: {uuid}"
        raise _NVMLError(msg, self.NVML_ERROR_UNKNOWN)

    def nvmlDeviceGetHandleByPciBusId(self, bus_id):  # noqa: N802
        self.calls.append("nvmlDeviceGetHandleByPciBusId")
        target = str(bus_id).lower()
        for device in self.devices:
            if device.bdf.lower() == target:
                return device
        msg = f"device bdf not found: {bus_id}"
        raise _NVMLError(msg, self.NVML_ERROR_UNKNOWN)

    # NVLink and topology.

    def nvmlDeviceGetNvLinkState(self, handle, link):  # noqa: N802
        self.calls.append("nvmlDeviceGetNvLinkState")
        if link in handle.nvlink_state_error_lanes:
            msg = f"nvlink state error on lane {link}"
            raise _NVMLError(msg, self.NVML_ERROR_NOT_SUPPORTED)
        return (
            self.NVML_FEATURE_ENABLED
            if link in handle.nvlink_links
            else self.NVML_FEATURE_DISABLED
        )

    def nvmlDeviceGetNvLinkRemoteDeviceType(self, handle, link):  # noqa: N802
        self.calls.append("nvmlDeviceGetNvLinkRemoteDeviceType")
        if not self.nvlink_remote_type_supported:
            msg = "remote device type not supported"
            raise _NVMLError(msg, self.NVML_ERROR_NOT_SUPPORTED)
        if link not in handle.nvlink_links:
            msg = "inactive link"
            raise _NVMLError(msg, self.NVML_ERROR_NOT_SUPPORTED)
        return handle.nvlink_links[link][0]

    def nvmlDeviceGetNvLinkRemotePciInfo(self, handle, link):  # noqa: N802
        self.calls.append("nvmlDeviceGetNvLinkRemotePciInfo")
        if not self.nvlink_remote_pci_supported:
            msg = "remote pci info not supported"
            raise _NVMLError(msg, self.NVML_ERROR_NOT_SUPPORTED)
        if link not in handle.nvlink_links or handle.nvlink_links[link][1] is None:
            msg = "no remote pci info"
            raise _NVMLError(msg, self.NVML_ERROR_NOT_SUPPORTED)
        remote_bdf = handle.nvlink_links[link][1]
        domain = remote_bdf.split(":", 1)[0]
        if len(domain) > 4:
            # Simulate 16-byte busIdLegacy truncation on 32-bit PCI domains.
            return SimpleNamespace(busId=remote_bdf, busIdLegacy=remote_bdf[:15])
        return SimpleNamespace(busId=f"0000{remote_bdf}", busIdLegacy=remote_bdf)

    def nvmlDeviceGetTopologyCommonAncestor(self, handle1, handle2):  # noqa: N802
        self.calls.append("nvmlDeviceGetTopologyCommonAncestor")
        if (handle1.uuid, handle2.uuid) in self.topology_ancestors:
            return self.topology_ancestors[(handle1.uuid, handle2.uuid)]
        if (handle2.uuid, handle1.uuid) in self.topology_ancestors:
            return self.topology_ancestors[(handle2.uuid, handle1.uuid)]
        if handle1.bdf.lower() == handle2.bdf.lower():
            return self.NVML_TOPOLOGY_INTERNAL
        if handle1.numa and handle2.numa and handle1.numa != handle2.numa:
            return self.NVML_TOPOLOGY_SYSTEM
        return self.NVML_TOPOLOGY_HOSTBRIDGE

    # Identity and capability.

    def nvmlDeviceGetUUID(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetUUID")
        return handle.uuid

    def nvmlDeviceGetName(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetName")
        _raise_query_error(handle, "name")
        return handle.name

    def nvmlDeviceGetCudaComputeCapability(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetCudaComputeCapability")
        return list(handle.compute_capability)

    def nvmlDeviceGetPciInfo(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetPciInfo")
        # The legacy tuple is uppercase hexadecimal, as NVML formats it.
        return SimpleNamespace(busIdLegacy=handle.bdf)

    def nvmlDeviceGetMemoryAffinity(self, handle, size, scope):  # noqa: N802
        self.calls.append("nvmlDeviceGetMemoryAffinity")
        msg = "no memory affinity"
        raise _NVMLError(msg)

    def nvmlDeviceGetNumGpuCores(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetNumGpuCores")
        return handle.cores

    def nvmlDeviceGetMinorNumber(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetMinorNumber")
        if handle.minor_number is None:
            msg = "no minor number"
            raise _NVMLError(msg)
        return handle.minor_number

    def nvmlDeviceGetPowerManagementDefaultLimit(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetPowerManagementDefaultLimit")
        return handle.power_limit

    def nvmlDeviceGetGpuFabricInfoV(self, handle, info_ref):  # noqa: N802
        self.calls.append("nvmlDeviceGetGpuFabricInfoV")
        return self.NVML_ERROR_NOT_SUPPORTED

    # Memory.

    def nvmlDeviceGetMemoryInfo(self, handle, version=None):  # noqa: N802
        self.calls.append("nvmlDeviceGetMemoryInfo")
        self.memory_versions.append(version)
        if version is not None and not self.memory_v2_driver:
            msg = "no v2 memory info"
            raise _NVMLError(msg)
        return SimpleNamespace(
            total=handle.memory,
            used=handle.memory_used,
            free=handle.memory - handle.memory_used,
        )

    def nvmlDeviceGetMemoryBusWidth(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetMemoryBusWidth")
        if handle.memory_bus_width is None:
            msg = "no memory bus width"
            raise _NVMLError(msg)
        return handle.memory_bus_width

    def nvmlDeviceGetEccMode(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetEccMode")
        return [handle.ecc_mode, handle.ecc_mode]

    def nvmlDeviceGetMemoryErrorCounter(self, handle, error_type, scope, location):  # noqa: N802
        self.calls.append("nvmlDeviceGetMemoryErrorCounter")
        self.ecc_counter_reads.append((scope, location))
        error_code = getattr(handle, "ecc_counter_error_code", None)
        if error_code is not None:
            msg = "ECC counter unreadable"
            raise _NVMLError(msg, error_code)
        # The aggregate and the volatile counter are different registers, so
        # the fake answers them differently: a verdict that names the
        # aggregate counter cannot be satisfied by the volatile one.
        if scope == self.NVML_AGGREGATE_ECC:
            aggregate_errors = getattr(handle, "aggregate_ecc_errors", None)
            if aggregate_errors is not None:
                return aggregate_errors
        return handle.ecc_errors

    def nvmlDeviceGetFieldValues(self, handle, fieldIds):  # noqa: N802, N803
        self.calls.append("nvmlDeviceGetFieldValues")
        error_code = getattr(handle, "field_values_error_code", None)
        if error_code is not None:
            msg = "field values unreadable"
            raise _NVMLError(msg, error_code)
        nvlink_count = getattr(handle, "nvlink_count", 0)
        values = {
            self.NVML_FI_DEV_NVLINK_LINK_COUNT: nvlink_count if nvlink_count else None,
            self.NVML_FI_DEV_GET_GPU_RECOVERY_ACTION: getattr(
                handle,
                "recovery_action",
                None,
            ),
            self.NVML_FI_DEV_RESET_STATUS: getattr(handle, "reset_status", None),
        }
        return [
            self._field_value(field_id, values.get(field_id)) for field_id in fieldIds
        ]

    @staticmethod
    def _field_value(field_id, value):
        if value is None:
            return SimpleNamespace(nvmlReturn=_FakeNVML.NVML_ERROR_NOT_SUPPORTED)
        return SimpleNamespace(
            fieldId=field_id,
            nvmlReturn=_FakeNVML.NVML_SUCCESS,
            valueType=_FakeNVML.NVML_VALUE_TYPE_UNSIGNED_INT,
            value=SimpleNamespace(uiVal=value),
        )

    # Usage.

    def nvmlDeviceGetUtilizationRates(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetUtilizationRates")
        return SimpleNamespace(gpu=handle.cores_utilization, memory=0)

    def nvmlDeviceGetTemperature(self, handle, sensor):  # noqa: N802
        self.calls.append("nvmlDeviceGetTemperature")
        return handle.temperature

    def nvmlDeviceGetPowerUsage(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetPowerUsage")
        return handle.power_used

    def nvmlGpmQueryDeviceSupport(self, handle):  # noqa: N802
        self.calls.append("nvmlGpmQueryDeviceSupport")
        return SimpleNamespace(isSupportedDevice=int(handle.sm_util is not None))

    def nvmlGpmSampleAlloc(self):  # noqa: N802
        self.calls.append("nvmlGpmSampleAlloc")
        sample_id = self._next_sample_id
        self._next_sample_id += 1
        self.live_samples.add(sample_id)
        return sample_id

    def nvmlGpmSampleFree(self, sample):  # noqa: N802
        self.calls.append("nvmlGpmSampleFree")
        self._free_calls += 1
        self.freed_samples.append(sample)
        self.live_samples.discard(sample)
        if (
            self.free_error_on_call is not None
            and self._free_calls == self.free_error_on_call
        ):
            msg = "failed to free GPM sample"
            raise _NVMLError(msg, self.NVML_ERROR_UNKNOWN)

    def nvmlGpmSampleGet(self, handle, sample):  # noqa: N802
        self.calls.append("nvmlGpmSampleGet")
        self._samples[sample] = handle

    def nvmlGpmMigSampleGet(self, handle, gpu_instance_id, sample):  # noqa: N802
        self.calls.append("nvmlGpmMigSampleGet")
        self._samples[sample] = next(
            (
                mig
                for mig in handle.mig_devices or []
                if mig.gpu_instance_id == gpu_instance_id
            ),
            None,
        )

    def nvmlGpmMetricsGet(self, metrics):  # noqa: N802
        self.calls.append("nvmlGpmMetricsGet")
        target = self._samples.get(metrics.sample2) or self._samples.get(
            metrics.sample1,
        )
        for idx in range(metrics.numMetrics):
            entry = metrics.metrics[idx]
            if entry.metricId == self.NVML_GPM_METRIC_SM_UTIL:
                ret = getattr(target, "sm_util_return", None)
                val = getattr(target, "sm_util", None)
                if ret is not None:
                    entry.nvmlReturn = ret
                    entry.value = 0.0
                elif val is not None:
                    entry.nvmlReturn = self.NVML_SUCCESS
                    entry.value = float(val)
                else:
                    entry.nvmlReturn = self.NVML_SUCCESS
                    entry.value = float("nan")
            else:
                entry.nvmlReturn = self.NVML_SUCCESS
                entry.value = float("nan")

    # MIG.

    def nvmlDeviceGetMigMode(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetMigMode")
        mode = (
            self.NVML_DEVICE_MIG_DISABLE
            if handle.mig_devices is None
            else self.NVML_DEVICE_MIG_ENABLE
        )
        return mode, mode

    def nvmlDeviceGetMaxMigDeviceCount(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetMaxMigDeviceCount")
        return 7

    def nvmlDeviceGetMigDeviceHandleByIndex(self, handle, index):  # noqa: N802
        self.calls.append("nvmlDeviceGetMigDeviceHandleByIndex")
        migs = handle.mig_devices or []
        if index >= len(migs):
            msg = "no MIG device at that slot"
            raise _NVMLError(msg)
        return migs[index]

    def nvmlDeviceGetGpuInstanceId(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetGpuInstanceId")
        return handle.gpu_instance_id

    def nvmlDeviceGetComputeInstanceId(self, handle):  # noqa: N802
        self.calls.append("nvmlDeviceGetComputeInstanceId")
        return handle.compute_instance_id

    def nvmlDeviceGetGpuInstanceById(self, handle, gpu_instance_id):  # noqa: N802
        self.calls.append("nvmlDeviceGetGpuInstanceById")
        return SimpleNamespace(card=handle, gpu_instance_id=gpu_instance_id)

    def nvmlGpuInstanceGetComputeInstanceById(self, gpu_instance, compute_instance_id):  # noqa: N802
        self.calls.append("nvmlGpuInstanceGetComputeInstanceById")
        return SimpleNamespace(compute_instance_id=compute_instance_id)

    def nvmlGpuInstanceGetInfo(self, gpu_instance):  # noqa: N802
        self.calls.append("nvmlGpuInstanceGetInfo")
        return SimpleNamespace(profileId=0)

    def nvmlComputeInstanceGetInfo(self, compute_instance):  # noqa: N802
        self.calls.append("nvmlComputeInstanceGetInfo")
        return SimpleNamespace(profileId=0)

    def nvmlDeviceGetGpuInstanceProfileInfo(self, handle, profile_id):  # noqa: N802
        self.calls.append("nvmlDeviceGetGpuInstanceProfileInfo")
        if profile_id != 0:
            msg = "no such GPU instance profile"
            raise _NVMLError(msg)
        return SimpleNamespace(
            id=0,
            memorySizeMB=self.mig_profile_memory_mb,
            sliceCount=1,
            name=self.mig_profile_name,
        )

    def nvmlGpuInstanceGetComputeInstanceProfileInfo(  # noqa: N802
        self,
        gpu_instance,
        profile_id,
        engine_profile_id,
    ):
        self.calls.append("nvmlGpuInstanceGetComputeInstanceProfileInfo")
        if (profile_id, engine_profile_id) != (0, 0):
            msg = "no such compute instance profile"
            raise _NVMLError(msg)
        return SimpleNamespace(id=0, multiprocessorCount=self.mig_profile_cores)


@pytest.fixture
def health_check(monkeypatch):
    """
    Turn the device health check on: it is opt-in, as the queries cost a
    driver call per device, so GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK defaults
    to true. A real module attribute is set because the env lookup is cached.
    """
    monkeypatch.setattr(
        nvidia.envs,
        "GPUSTACK_RUNTIME_DETECT_NO_HEALTH_CHECK",
        False,
        raising=False,
    )


@pytest.fixture
def fake_nvml(monkeypatch):
    """
    Install a fake binding in place of pynvml, and return the installer.
    """

    def _install(devices: list[_FakeDevice], **kwargs) -> _FakeNVML:
        fake = _FakeNVML(devices, **kwargs)
        monkeypatch.setattr(nvidia, "pynvml", fake)
        # is_supported() initializes the real driver, which the fake replaces.
        monkeypatch.setattr(NVIDIADetector, "is_supported", staticmethod(lambda: True))
        # The NUMA node comes from sysfs, so it is answered here instead of
        # letting the host decide what the test sees.
        monkeypatch.setattr(nvidia, "get_numa_node_by_bdf", lambda *_: "")
        # GPM samples over a 100 ms window of real time, twice per query.
        monkeypatch.setattr(nvidia.time, "sleep", lambda *_: None)
        return fake

    return _install


# --------------------------------------------------------------------------- #
# The information query.                                                      #
# --------------------------------------------------------------------------- #


def test_detect_info_reports_the_card(fake_nvml):
    fake = fake_nvml([_FakeDevice()])

    devices = NVIDIADetector().detect_info()

    assert len(devices) == 1
    device = devices[0]
    assert device.index == 0
    assert device.name == "NVIDIA L4"
    assert device.uuid == "GPU-0"
    assert device.driver_version == "580.65.06"
    assert device.runtime_version == "13.0"
    assert device.runtime_version_original == "13.0.0"
    assert device.compute_capability == "8.9"
    assert device.cores == 7424
    assert device.power == 72
    assert device.memory_status == DeviceMemoryStatusEnum.HEALTHY
    assert device.appendix == {
        "arch_family": "Ada-Lovelace",
        "mig": False,
        "bdf": "0000:6a:00.0",
        "minor_number": 0,
    }
    # The usage fields stay at their defaults: this query does not read them.
    assert device.cores_utilization == 0
    assert device.memory_used == 0
    assert device.memory_utilization == 0
    assert device.temperature is None
    assert device.power_used is None
    assert [call for call in fake.calls if call in _USAGE_CALLS] == []


def test_detect_info_issues_no_usage_call(fake_nvml):
    # A card supporting GPM and hosting MIG devices, i.e. every usage call the
    # detector knows is reachable.
    fake = fake_nvml(
        [
            _FakeDevice(
                uuid="GPU-0",
                name="NVIDIA H100 80GB HBM3",
                memory_bus_width=5120,
                sm_util=61.0,
                mig_devices=[_FakeMigDevice(uuid="MIG-0-0", sm_util=33.0)],
            ),
        ],
    )

    NVIDIADetector().detect_info()

    assert [call for call in fake.calls if call in _USAGE_CALLS] == []
    # ... while the inventory calls did happen.
    assert "nvmlDeviceGetMemoryInfo" in fake.calls
    assert "nvmlDeviceGetPowerManagementDefaultLimit" in fake.calls
    assert "nvmlDeviceGetMigDeviceHandleByIndex" in fake.calls


def test_detect_info_records_no_vgpu(fake_nvml):
    # Whole-card reporting: no virtual/PF/VF classification anywhere.
    fake_nvml([_FakeDevice(mig_devices=[_FakeMigDevice(uuid="MIG-0-0")])])

    devices = NVIDIADetector().detect_info()

    assert "vgpu" not in devices[0].appendix
    assert "vgpu" not in devices[0].appendix["mig_devices"][0]["appendix"]


def test_detect_info_omits_an_unreadable_minor_number(fake_nvml):
    fake_nvml([_FakeDevice(minor_number=None)])

    devices = NVIDIADetector().detect_info()

    assert "minor_number" not in devices[0].appendix


def test_detect_info_physical_index_priority_skips_unreadable_minor_number(
    fake_nvml,
    monkeypatch,
):
    monkeypatch.setattr(
        nvidia.envs,
        "GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY",
        True,
        raising=False,
    )
    fake_nvml(
        [
            _FakeDevice(uuid="GPU-0", minor_number=1),
            _FakeDevice(uuid="GPU-1", minor_number=None),
        ],
    )

    devices = NVIDIADetector().detect_info()

    assert [
        (dev.uuid, dev.index, dev.appendix.get("minor_number")) for dev in devices
    ] == [
        ("GPU-0", 1, 1),
    ]


@pytest.mark.parametrize(
    "error_code, query",
    [
        (_FakeNVML.NVML_ERROR_GPU_IS_LOST, "handle"),
        (_FakeNVML.NVML_ERROR_UNKNOWN, "handle"),
        (_FakeNVML.NVML_ERROR_RESET_REQUIRED, "handle"),
        (_FakeNVML.NVML_ERROR_INSUFFICIENT_POWER, "handle"),
        (_FakeNVML.NVML_ERROR_IRQ_ISSUE, "handle"),
        (_FakeNVML.NVML_ERROR_GPU_IS_LOST, "name"),
    ],
)
def test_detect_info_skips_a_card_that_cannot_be_queried(fake_nvml, error_code, query):
    fake_nvml(
        [
            _FakeDevice(uuid="GPU-0"),
            _FakeDevice(
                uuid="GPU-1",
                query_error_code=error_code,
                query_error_at=query,
            ),
            _FakeDevice(uuid="GPU-2"),
        ],
    )

    devices = NVIDIADetector().detect_info()

    assert [(dev.uuid, dev.index) for dev in devices] == [("GPU-0", 0), ("GPU-2", 2)]


def test_detect_info_fails_on_another_query_error(fake_nvml):
    fake_nvml(
        [
            _FakeDevice(uuid="GPU-0"),
            _FakeDevice(
                uuid="GPU-1",
                query_error_code=_FakeNVML.NVML_ERROR_NO_PERMISSION,
            ),
        ],
    )

    with pytest.raises(_NVMLError):
        NVIDIADetector().detect_info()


def test_detect_info_fails_when_no_card_can_be_queried(fake_nvml):
    fake_nvml(
        [_FakeDevice(query_error_code=_FakeNVML.NVML_ERROR_GPU_IS_LOST)],
    )

    with pytest.raises(_NVMLError):
        NVIDIADetector().detect_info()


def test_detect_info_keeps_mig_indexes_when_the_last_card_cannot_be_queried(
    fake_nvml,
):
    # MIG indexes are numbered above the cards' indexes. Skipping the card with
    # the largest index must not renumber the MIG devices of the other cards.
    def mig_indexes(lost: bool) -> list[int]:
        error = {"query_error_code": _FakeNVML.NVML_ERROR_GPU_IS_LOST} if lost else {}
        fake_nvml(
            [
                _mig_card(),
                _FakeDevice(uuid="GPU-1"),
                _FakeDevice(uuid="GPU-2", **error),
            ],
        )
        devices = NVIDIADetector().detect_info()
        return [mig["index"] for mig in devices[0].appendix["mig_devices"]]

    assert mig_indexes(lost=False) == [3, 4]
    assert mig_indexes(lost=True) == [3, 4]


def test_detect_info_keeps_physical_mig_indexes_when_a_card_cannot_be_queried(
    fake_nvml,
    monkeypatch,
):
    # With minor numbers as indexes, the card count is not the index namespace:
    # a card without a readable minor number is already left out.
    monkeypatch.setattr(
        nvidia.envs,
        "GPUSTACK_RUNTIME_DETECT_PHYSICAL_INDEX_PRIORITY",
        True,
        raising=False,
    )

    def mig_indexes(lost: bool) -> list[int]:
        error = {"query_error_code": _FakeNVML.NVML_ERROR_GPU_IS_LOST} if lost else {}
        fake_nvml(
            [
                _FakeDevice(uuid="GPU-A", minor_number=0, **error),
                _mig_card(minor_number=1),
                _FakeDevice(uuid="GPU-C", minor_number=None),
            ],
        )
        devices = NVIDIADetector().detect_info()
        card = next(dev for dev in devices if dev.index == 1)
        return [mig["index"] for mig in card.appendix["mig_devices"]]

    assert mig_indexes(lost=True) == mig_indexes(lost=False)


@pytest.mark.usefixtures("health_check")
def test_detect_info_reports_the_memory_health(fake_nvml):
    fake_nvml([_FakeDevice(ecc_errors=1)])

    devices = NVIDIADetector().detect_info()

    assert devices[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY


# --------------------------------------------------------------------------- #
# The health check fails open: a card the driver cannot answer is not judged. #
# --------------------------------------------------------------------------- #


@pytest.mark.usefixtures("health_check")
@pytest.mark.parametrize(
    "error_code",
    [
        _FakeNVML.NVML_ERROR_UNKNOWN,
        _FakeNVML.NVML_ERROR_NOT_SUPPORTED,
    ],
)
def test_detect_info_fails_open_on_an_ecc_query_error(fake_nvml, error_code):
    # A wedged GSP answers the ECC query with an error after its RPC timeout
    # (Xid 119). The operator treats a failed counter read as healthy, so the
    # runtime does too: only a readable counter may condemn a card.
    fake_nvml([_FakeDevice(ecc_counter_error_code=error_code)])

    devices = NVIDIADetector().detect_info()

    assert devices[0].memory_status == DeviceMemoryStatusEnum.HEALTHY


@pytest.mark.usefixtures("health_check")
@pytest.mark.parametrize(
    "knobs",
    [
        {"recovery_action": 1},  # Xid 154: GPU Reset Required.
        {"reset_status": 1},  # A pending/past reset.
    ],
)
def test_detect_info_reports_a_card_awaiting_reset(fake_nvml, knobs):
    # The recovery state survives a GSP failure that leaves the ECC counters
    # readable at zero, so the check probes it directly.
    fake_nvml([_FakeDevice(**knobs)])

    devices = NVIDIADetector().detect_info()

    assert devices[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY


@pytest.mark.usefixtures("health_check")
def test_detect_info_falls_back_to_ecc_when_the_recovery_fields_are_unreadable(
    fake_nvml,
):
    # An old driver or card answers the fields with an error apiece: cannot
    # judge, so the ECC verdict stands.
    fake_nvml([_FakeDevice(recovery_action=None, reset_status=None)])

    devices = NVIDIADetector().detect_info()

    assert devices[0].memory_status == DeviceMemoryStatusEnum.HEALTHY


@pytest.mark.usefixtures("health_check")
@pytest.mark.parametrize(
    "error_code",
    [
        _FakeNVML.NVML_ERROR_UNKNOWN,
        _FakeNVML.NVML_ERROR_NOT_SUPPORTED,
    ],
)
def test_detect_info_fails_open_on_a_field_values_error(fake_nvml, error_code):
    # The recovery fields are a kept probe, not a verdict on their own: a
    # failed read leaves the card unjudged, which is healthy.
    fake_nvml([_FakeDevice(field_values_error_code=error_code)])

    devices = NVIDIADetector().detect_info()

    assert devices[0].memory_status == DeviceMemoryStatusEnum.HEALTHY


@pytest.mark.usefixtures("health_check")
def test_detect_info_reports_a_card_awaiting_reset_after_an_ecc_query_error(
    fake_nvml,
):
    # The recovery state is a kept divergence: a failed counter read leaves the
    # probe to judge the card, and the probe reads a real value.
    fake_nvml(
        [
            _FakeDevice(
                ecc_counter_error_code=_FakeNVML.NVML_ERROR_UNKNOWN,
                recovery_action=1,
            ),
        ],
    )

    devices = NVIDIADetector().detect_info()

    assert devices[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY


def test_detect_issues_no_health_check_call_by_default(fake_nvml):
    # The check is opt-in: at the default, detection issues no ECC or
    # field-values call.
    fake = fake_nvml([_FakeDevice()])

    NVIDIADetector().detect()

    assert "nvmlDeviceGetMemoryErrorCounter" not in fake.calls
    assert "nvmlDeviceGetFieldValues" not in fake.calls


# --------------------------------------------------------------------------- #
# Memory is what the card can allocate, not its ECC-restored capacity.        #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "bus_width, ecc_mode",
    [
        (192, 1),  # L4: GDDR with ECC on -- where the operator would restore.
        (384, 1),  # L40S: the widest GDDR bus.
        (5120, 1),  # H100: HBM keeps ECC out of the user-visible memory anyway.
        (384, 0),  # GDDR, ECC off: nothing was carved out.
        (None, 1),  # An unreadable bus width.
    ],
)
def test_detect_info_reports_the_allocatable_memory(fake_nvml, bus_width, ecc_mode):
    # A deliberate divergence from the operator, which adds back the ~1/16 that
    # ECC parity carves out of a GDDR part. That capacity is not reachable, and
    # the operator's restored figure is a display value taking no part in
    # allocation -- but `memory` here does, and `memory - memory_used` has to
    # mean free space, so restoring it would over-commit the card.
    total = 23034
    fake_nvml(
        [
            _FakeDevice(
                memory=total * _MIB,
                memory_bus_width=bus_width,
                ecc_mode=ecc_mode,
            ),
        ],
    )

    devices = NVIDIADetector().detect_info()

    assert devices[0].memory == total


def test_detect_falls_back_to_the_host_memory(fake_nvml, monkeypatch):
    # A deliberate divergence from the operator, which skips such a device.
    fake_nvml([_FakeDevice(memory=0, memory_used=0)])
    monkeypatch.setattr(nvidia, "get_memory", lambda: (65536, 4096))

    detector = NVIDIADetector()
    devices = detector.detect_info()

    assert devices[0].memory == 65536
    assert devices[0].memory_used == 0

    detector.detect_usage(devices)

    assert devices[0].memory_used == 4096
    assert devices[0].memory_utilization == get_utilization(4096, 65536)


# --------------------------------------------------------------------------- #
# The v2 memory structure.                                                    #
# --------------------------------------------------------------------------- #


def test_detect_info_prefers_the_v2_memory_structure(fake_nvml):
    fake = fake_nvml([_FakeDevice()])

    NVIDIADetector().detect_info()

    # The packed struct version the driver validates, not a plain ordinal.
    assert fake.memory_versions == [fake.nvmlMemory_v2]


def test_detect_info_falls_back_to_the_v1_memory_structure(fake_nvml):
    fake = fake_nvml([_FakeDevice()], memory_v2_driver=False)

    devices = NVIDIADetector().detect_info()

    assert fake.memory_versions == [fake.nvmlMemory_v2, None]
    assert devices[0].memory == 23034


def test_detect_info_skips_the_v2_call_the_binding_lacks(fake_nvml):
    fake = fake_nvml([_FakeDevice()], memory_v2_binding=False)

    devices = NVIDIADetector().detect_info()

    assert fake.memory_versions == [None]
    assert devices[0].memory == 23034


# --------------------------------------------------------------------------- #
# The usage query.                                                            #
# --------------------------------------------------------------------------- #


def test_detect_fills_the_usage_fields(fake_nvml):
    fake_nvml([_FakeDevice()])

    devices = NVIDIADetector().detect()

    device = devices[0]
    assert device.cores_utilization == 12
    assert device.memory_used == 1024
    # The three memory fields of one card agree: the utilization is measured
    # against the same total that `memory` reports.
    assert device.memory == 23034
    assert device.memory_utilization == get_utilization(1024, 23034)
    assert device.memory_status == DeviceMemoryStatusEnum.HEALTHY
    assert device.temperature == 47
    assert device.power_used == 30


def test_detect_without_usage_leaves_the_usage_fields_alone(fake_nvml):
    fake = fake_nvml([_FakeDevice()])

    devices = NVIDIADetector().detect(usage=False)

    assert devices[0].cores_utilization == 0
    assert devices[0].temperature is None
    assert [call for call in fake.calls if call in _USAGE_CALLS] == []


def test_detect_usage_merges_into_the_given_devices(fake_nvml):
    fake_nvml([_FakeDevice(uuid="GPU-0"), _FakeDevice(uuid="GPU-1")])
    detector = NVIDIADetector()
    devices = detector.detect_info()

    merged = detector.detect_usage(devices)

    assert merged is devices
    assert [device.temperature for device in devices] == [47, 47]
    # The information fields survive the merge.
    assert [device.uuid for device in devices] == ["GPU-0", "GPU-1"]
    assert [device.name for device in devices] == ["NVIDIA L4"] * 2
    assert [device.memory for device in devices] == [23034] * 2


def test_detect_usage_skips_a_card_that_cannot_be_queried(fake_nvml):
    fake = fake_nvml(
        [
            _FakeDevice(uuid="GPU-0"),
            _FakeDevice(uuid="GPU-1"),
            _FakeDevice(uuid="GPU-2"),
        ],
    )
    detector = NVIDIADetector()
    devices = detector.detect_info()
    # The card falls off the bus between the two queries.
    fake.devices[1].query_error_code = _FakeNVML.NVML_ERROR_GPU_IS_LOST

    detector.detect_usage(devices)

    assert [device.temperature for device in devices] == [47, None, 47]


def test_detect_usage_fails_when_no_card_can_be_queried(fake_nvml):
    fake = fake_nvml([_FakeDevice(uuid="GPU-0"), _FakeDevice(uuid="GPU-1")])
    detector = NVIDIADetector()
    devices = detector.detect_info()
    for device in fake.devices:
        device.query_error_code = _FakeNVML.NVML_ERROR_GPU_IS_LOST

    with pytest.raises(_NVMLError):
        detector.detect_usage(devices)


def test_detect_usage_detects_the_information_first(fake_nvml):
    fake_nvml([_FakeDevice()])

    devices = NVIDIADetector().detect_usage()

    assert [device.uuid for device in devices] == ["GPU-0"]
    assert devices[0].cores_utilization == 12


def test_detect_usage_uses_nvml_utilization_rates_for_whole_gpu(fake_nvml):
    fake = fake_nvml([_FakeDevice(cores_utilization=100, sm_util=18.0)])

    devices = NVIDIADetector().detect()

    assert devices[0].cores_utilization == 100
    assert "nvmlDeviceGetUtilizationRates" in fake.calls
    assert [call for call in fake.calls if call.startswith("nvmlGpm")] == []


def test_detect_usage_skips_whole_card_utilization_when_mig_enabled(fake_nvml):
    fake = fake_nvml([_mig_card()])

    devices = NVIDIADetector().detect()

    assert devices[0].cores_utilization == 0
    assert "nvmlDeviceGetUtilizationRates" not in fake.calls
    assert "nvmlGpmSampleGet" not in fake.calls
    assert "nvmlGpmMigSampleGet" in fake.calls


def test_detect_mig_usage_queries_gpm_sm_util(fake_nvml):
    fake_nvml(
        [
            _mig_card(
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-0-0",
                        gpu_instance_id=1,
                        sm_util=24.4,
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-1",
                        gpu_instance_id=2,
                        sm_util_return=_FakeNVML.NVML_ERROR_UNKNOWN,
                        sm_util=44.0,
                    ),
                ],
            ),
        ],
    )

    devices = NVIDIADetector().detect()

    mig_devices = devices[0].appendix["mig_devices"]
    assert [mig["cores_utilization"] for mig in mig_devices] == [24, None]


def test_gpm_ignores_per_metric_error_and_clamps_values(fake_nvml):
    fake_nvml(
        [
            _mig_card(
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-0-0",
                        gpu_instance_id=1,
                        sm_util_return=_FakeNVML.NVML_ERROR_UNKNOWN,
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-1",
                        gpu_instance_id=2,
                        sm_util=float("nan"),
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-2",
                        gpu_instance_id=3,
                        sm_util=float("inf"),
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-3",
                        gpu_instance_id=4,
                        sm_util=float("-inf"),
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-4",
                        gpu_instance_id=5,
                        sm_util=-5.0,
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-5",
                        gpu_instance_id=6,
                        sm_util=105.9,
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-6",
                        gpu_instance_id=7,
                        sm_util=99.99,
                    ),
                ],
            ),
        ],
    )

    devices = NVIDIADetector().detect()

    mig_devices = devices[0].appendix["mig_devices"]
    assert [mig["cores_utilization"] for mig in mig_devices] == [
        None,
        None,
        None,
        None,
        0,
        100,
        100,
    ]


def test_gpm_sample_free_error_does_not_leak_or_abort(fake_nvml, monkeypatch):
    now = 100.0
    fake = fake_nvml(
        [
            _mig_card(
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-0-0",
                        gpu_instance_id=1,
                        sm_util=42.0,
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-1",
                        gpu_instance_id=2,
                        sm_util=77.0,
                    ),
                ],
            ),
        ],
    )
    monkeypatch.setattr(nvidia, "_monotonic", lambda: now)
    det = NVIDIADetector()

    # Cold start retains sample2; failing to free sample1 must not abort.
    fake.free_error_on_call = 1
    devices = det.detect()
    mig_devices = devices[0].appendix["mig_devices"]
    assert [mig["cores_utilization"] for mig in mig_devices] == [42, 77]
    assert len(fake.freed_samples) == 2
    assert len(fake.live_samples) == 2

    # Rapid poll takes isolated samples (retain=False): raising on sample1 free
    # must still free sample2 without leaking either isolated buffer.
    fake.freed_samples.clear()
    fake.free_error_on_call = fake._free_calls + 1  # noqa: SLF001
    now += 0.05
    det.detect_usage(devices)
    assert len(fake.freed_samples) == 4
    assert len(fake.live_samples) == 2


def test_gpm_negative_elapsed_takes_isolated_without_evicting_cache(
    fake_nvml,
    monkeypatch,
):
    now = 100.0
    fake = fake_nvml(
        [
            _mig_card(
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-0-0",
                        gpu_instance_id=1,
                        sm_util=50.0,
                    ),
                ],
            ),
        ],
    )
    monkeypatch.setattr(nvidia, "_monotonic", lambda: now)
    det = NVIDIADetector()
    devices = det.detect_info()
    det.detect_usage(devices)
    cached_before = set(fake.live_samples)

    # Simulate an overlapping thread reading a timestamp earlier than captured_at.
    now = 99.99
    det.detect_usage(devices)
    assert fake.live_samples == cached_before


def test_gpm_samples_freed_on_nvml_shutdown(fake_nvml, monkeypatch):
    fake = fake_nvml(
        [
            _mig_card(
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-0-0",
                        gpu_instance_id=1,
                        sm_util=50.0,
                    ),
                ],
            ),
        ],
    )
    NVIDIADetector().detect()
    assert len(fake.live_samples) == 1

    monkeypatch.setattr(real_pynvml, "_libInitialized", True)
    monkeypatch.setattr(real_pynvml, "_original_nvmlShutdown", lambda: None)
    real_pynvml.nvmlShutdown()

    assert fake.live_samples == set()


def test_gpm_unexpected_exception_frees_batched_samples(fake_nvml, monkeypatch):
    fake = fake_nvml(
        [
            _mig_card(
                mig_devices=[
                    _FakeMigDevice(uuid="MIG-0-0", gpu_instance_id=1, sm_util=42.0),
                    _FakeMigDevice(uuid="MIG-0-1", gpu_instance_id=2, sm_util=77.0),
                ],
            ),
        ],
    )

    def _boom(_metrics):
        msg = "unexpected allocation error"
        raise MemoryError(msg)

    monkeypatch.setattr(fake, "nvmlGpmMetricsGet", _boom)

    det = NVIDIADetector()
    devices = det.detect_info()
    with pytest.raises(MemoryError):
        det.detect_usage(devices)

    assert fake.live_samples == set()


def test_gpm_batches_mig_cold_start_and_uses_zero_sleep_delta_on_steady_state(
    fake_nvml,
    monkeypatch,
):
    now = 100.0
    sleeps: list[float] = []
    fake = fake_nvml(
        [
            _mig_card(
                uuid="GPU-0",
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-0-0",
                        gpu_instance_id=1,
                        sm_util=21.0,
                    ),
                    _FakeMigDevice(
                        uuid="MIG-0-1",
                        gpu_instance_id=2,
                        sm_util=32.0,
                    ),
                ],
            ),
            _mig_card(
                uuid="GPU-1",
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-1-0",
                        gpu_instance_id=1,
                        sm_util=43.0,
                    ),
                    _FakeMigDevice(
                        uuid="MIG-1-1",
                        gpu_instance_id=2,
                        sm_util=54.0,
                    ),
                ],
            ),
        ],
    )
    monkeypatch.setattr(nvidia, "_monotonic", lambda: now)
    monkeypatch.setattr(nvidia.time, "sleep", lambda dt: sleeps.append(dt))

    det = NVIDIADetector()
    devices = det.detect_info()

    # Cold start across 4 MIG instances on 2 cards: single batched sleep.
    det.detect_usage(devices)
    assert [
        mig["cores_utilization"]
        for dev in devices
        for mig in dev.appendix["mig_devices"]
    ] == [21, 32, 43, 54]
    assert len(sleeps) == 1
    assert len(fake.live_samples) == 4

    # Steady-state poll 5s later: zero sleep, continuous delta, old samples freed.
    sleeps.clear()
    now += 5.0
    fake.devices[0].mig_devices[0].sm_util = 65.0
    fake.devices[1].mig_devices[1].sm_util = 87.0
    det.detect_usage(devices)
    assert [
        mig["cores_utilization"]
        for dev in devices
        for mig in dev.appendix["mig_devices"]
    ] == [65, 32, 43, 87]
    assert sleeps == []
    assert len(fake.live_samples) == 4

    # Rapid poll (< min_interval): isolated sample, cached samples preserved.
    sleeps.clear()
    now += 0.05
    fake.devices[0].mig_devices[0].sm_util = 70.0
    det.detect_usage(devices)
    assert devices[0].appendix["mig_devices"][0]["cores_utilization"] == 70
    assert len(sleeps) == 1
    assert len(fake.live_samples) == 4

    # Stale poll (> max_interval): expired samples freed and re-bootstrapped in one sleep.
    sleeps.clear()
    now += 400.0
    fake.devices[0].mig_devices[0].sm_util = 91.0
    det.detect_usage(devices)
    assert devices[0].appendix["mig_devices"][0]["cores_utilization"] == 91
    assert len(sleeps) == 1
    assert len(fake.live_samples) == 4

    # MIG destroy & recreate (same gpu_instance_id, new UUID) + removal: pruned and freed.
    sleeps.clear()
    now += 5.0
    fake.devices[0].mig_devices = [
        _FakeMigDevice(uuid="MIG-0-0", gpu_instance_id=1, sm_util=15.0),
        _FakeMigDevice(uuid="MIG-0-NEW", gpu_instance_id=2, sm_util=25.0),
    ]
    fake.devices[1].mig_devices = [
        _FakeMigDevice(uuid="MIG-1-0", gpu_instance_id=1, sm_util=35.0),
    ]
    refreshed = det.detect_info()
    det.detect_usage(refreshed)
    assert [
        mig["cores_utilization"]
        for dev in refreshed
        for mig in dev.appendix["mig_devices"]
    ] == [15, 25, 35]
    # Only MIG-0-NEW is cold; MIG-0-0 and MIG-1-0 reuse cached samples.
    assert len(sleeps) == 1
    assert len(fake.live_samples) == 3


@pytest.mark.usefixtures("health_check")
def test_detect_usage_reports_the_memory_health(fake_nvml):
    fake_nvml([_FakeDevice(ecc_errors=1)])

    devices = NVIDIADetector().detect()

    assert devices[0].memory_status == DeviceMemoryStatusEnum.UNHEALTHY


# --------------------------------------------------------------------------- #
# The MIG devices, which stay in the card's appendix.                         #
# --------------------------------------------------------------------------- #


def _mig_card(
    mig_devices: list[_FakeMigDevice] | None = None,
    uuid: str = "GPU-0",
    **kwargs,
) -> _FakeDevice:
    return _FakeDevice(
        uuid=uuid,
        name="NVIDIA A100-SXM4-40GB",
        compute_capability=(8, 0),
        memory=40960 * _MIB,
        memory_bus_width=5120,
        # GPM is queried on the card, whether the sample is the card's or an
        # instance's.
        sm_util=55.0,
        mig_devices=mig_devices
        if mig_devices is not None
        else [
            _FakeMigDevice(uuid="MIG-0-0", gpu_instance_id=1, sm_util=33.0),
            _FakeMigDevice(uuid="MIG-0-1", gpu_instance_id=2, sm_util=44.0),
        ],
        **kwargs,
    )


def test_detect_info_keeps_the_mig_devices_in_the_appendix(fake_nvml):
    fake_nvml([_mig_card()])

    devices = NVIDIADetector().detect_info()

    assert devices[0].appendix["mig"] is True
    mig_devices = devices[0].appendix["mig_devices"]
    assert [mig["uuid"] for mig in mig_devices] == ["MIG-0-0", "MIG-0-1"]
    assert [mig["name"] for mig in mig_devices] == ["1g.5gb"] * 2
    # Numbered by index_mig_devices: a block above the cards' own indexes.
    assert [mig["index"] for mig in mig_devices] == [1, 2]
    assert [mig["memory"] for mig in mig_devices] == [4864] * 2
    assert [mig["cores"] for mig in mig_devices] == [14] * 2
    assert mig_devices[0]["appendix"]["sliced"] is True
    assert mig_devices[0]["appendix"]["mig"] is True
    assert mig_devices[0]["appendix"]["gpu_instance_id"] == 1
    # The usage fields of an instance stay at their defaults too.
    assert mig_devices[0]["cores_utilization"] == 0
    assert mig_devices[0]["memory_used"] == 0
    assert mig_devices[0]["memory_utilization"] == 0
    assert mig_devices[0]["temperature"] is None
    assert mig_devices[0]["power_used"] is None


def test_detect_fills_the_mig_devices_usage(fake_nvml):
    fake_nvml([_mig_card()])

    devices = NVIDIADetector().detect()

    mig_devices = devices[0].appendix["mig_devices"]
    assert [mig["cores_utilization"] for mig in mig_devices] == [33, 44]
    assert [mig["memory_used"] for mig in mig_devices] == [512] * 2
    assert [mig["memory_utilization"] for mig in mig_devices] == [
        get_utilization(512, 4864),
    ] * 2
    assert [mig["memory_status"] for mig in mig_devices] == [
        DeviceMemoryStatusEnum.HEALTHY,
    ] * 2
    # An instance reports neither temperature nor power, so it carries the
    # card's, as the information query's entries do.
    assert [mig["temperature"] for mig in mig_devices] == [47] * 2
    assert [mig["power_used"] for mig in mig_devices] == [30] * 2
    # The instances' own information fields are untouched by the merge.
    assert [mig["index"] for mig in mig_devices] == [1, 2]
    assert [mig["memory"] for mig in mig_devices] == [4864] * 2


@pytest.mark.usefixtures("health_check")
def test_detect_reports_a_mig_device_with_aggregate_ecc_errors(fake_nvml):
    # The aggregate-ECC check on MIG entries is a kept divergence: it reads a
    # real count, so it still condemns the instance it read.
    fake = fake_nvml(
        [
            _mig_card(
                mig_devices=[
                    _FakeMigDevice(
                        uuid="MIG-0-0",
                        gpu_instance_id=1,
                        # The volatile counter reads zero and the aggregate one
                        # does not, so only a read of the aggregate counter
                        # condemns the instance.
                        ecc_errors=0,
                        aggregate_ecc_errors=2,
                    ),
                    _FakeMigDevice(uuid="MIG-0-1", gpu_instance_id=2),
                ],
            ),
        ],
    )

    det = NVIDIADetector()
    expected = [
        DeviceMemoryStatusEnum.UNHEALTHY,
        DeviceMemoryStatusEnum.HEALTHY,
    ]

    # Both queries read the aggregate counter of every instance, so the
    # information query's verdict is not lost to the usage query's.
    info = det.detect_info()
    assert [mig["memory_status"] for mig in info[0].appendix["mig_devices"]] == expected
    dev = det.detect()
    assert [mig["memory_status"] for mig in dev[0].appendix["mig_devices"]] == expected
    # The verdict came from the aggregate counter, not from the volatile one.
    assert any(
        scope == fake.NVML_AGGREGATE_ECC and location == fake.NVML_MEMORY_LOCATION_SRAM
        for scope, location in fake.ecc_counter_reads
    )


def test_detect_reports_a_mig_enabled_card_without_instances(fake_nvml):
    # MIG on, nothing partitioned yet: the card is still the reported device.
    fake_nvml([_FakeDevice(mig_devices=[])])

    devices = NVIDIADetector().detect()

    assert len(devices) == 1
    assert devices[0].appendix["mig"] is True
    assert devices[0].appendix["mig_devices"] == []


# --------------------------------------------------------------------------- #
# Topology: NVSwitch, partial/dead NVLinks, P2P NVLink bridges, and MIG.      #
# --------------------------------------------------------------------------- #


def _nvswitch_links(active_count: int) -> dict[int, tuple[int, str | None]]:
    return dict.fromkeys(
        range(active_count),
        (_FakeNVML.NVML_NVLINK_DEVICE_TYPE_SWITCH, None),
    )


def _p2p_links(
    remote_bdf: str,
    count: int,
) -> dict[int, tuple[int, str | None]]:
    return dict.fromkeys(
        range(count),
        (_FakeNVML.NVML_NVLINK_DEVICE_TYPE_GPU, remote_bdf),
    )


def test_topology_nvswitch_dead_gpu_falls_back_to_pcie(fake_nvml, monkeypatch):
    fake_devices = [
        _FakeDevice(
            uuid=f"GPU-{i}",
            name="NVIDIA H100 80GB HBM3",
            minor_number=i,
            bdf=f"0000:{0x10 + i:02x}:00.0",
            numa="0" if i < 4 else "1",
            nvlink_count=18,
            nvlink_links=_nvswitch_links(0 if i == 3 else 18),
        )
        for i in range(8)
    ]
    fake_nvml(fake_devices)
    monkeypatch.setattr(
        nvidia,
        "get_numa_node_by_bdf",
        lambda bdf: next(
            (d.numa for d in fake_devices if d.bdf.lower() == bdf.lower()),
            "",
        ),
    )
    monkeypatch.setattr(
        nvidia,
        "map_numa_node_to_cpu_affinity",
        lambda numa: "0-51" if numa == "0" else "52-103",
    )

    topo = NVIDIADetector().get_topology()
    assert topo is not None

    # Healthy pairs stay LINK (NV18).
    for i in range(8):
        for j in range(i + 1, 8):
            if i == 3 or j == 3:
                expected = (
                    TopologyDistanceEnum.PHB
                    if (i < 4) == (j < 4)
                    else TopologyDistanceEnum.SYS
                )
                assert topo.devices_distances[i][j] == expected
                assert topo.devices_distances[j][i] == expected
            else:
                assert topo.devices_distances[i][j] == TopologyDistanceEnum.LINK
                assert topo.devices_distances[j][i] == TopologyDistanceEnum.LINK

    structured = topo.to_structured_dict()
    assert structured["devices"][3]["links_count"] == 18
    assert structured["devices"][3]["links_active_count"] == 0
    assert structured["devices"][3]["degraded"] is True
    for i in range(8):
        if i != 3:
            assert structured["devices"][i]["degraded"] is False
            assert structured["devices"][i]["links_active_count"] == 18

    assert structured["labels"][0][1] == "NV18"
    assert structured["labels"][0][3] == "PHB"
    assert structured["labels"][3][4] == "SYS"
    assert structured["tiers"][0][1] == "fast"
    assert structured["tiers"][0][3] == "host"
    assert structured["tiers"][3][4] == "cross_cpu"
    assert structured["cross_cpu_pairs"] == [[3, 4], [3, 5], [3, 6], [3, 7]]
    assert structured["degraded_pairs"] == [
        [0, 3],
        [1, 3],
        [2, 3],
        [3, 4],
        [3, 5],
        [3, 6],
        [3, 7],
    ]


def test_topology_nvswitch_partial_active_links_marks_degraded(
    fake_nvml,
    monkeypatch,
):
    fake_devices = [
        _FakeDevice(
            uuid=f"GPU-{i}",
            name="NVIDIA H100 80GB HBM3",
            minor_number=i,
            bdf=f"0000:{0x20 + i:02x}:00.0",
            numa="0" if i < 4 else "1",
            nvlink_count=18,
            nvlink_links=_nvswitch_links(12 if i == 3 else 18),
        )
        for i in range(8)
    ]
    fake_nvml(fake_devices)
    monkeypatch.setattr(
        nvidia,
        "get_numa_node_by_bdf",
        lambda bdf: next(
            (d.numa for d in fake_devices if d.bdf.lower() == bdf.lower()),
            "",
        ),
    )
    monkeypatch.setattr(
        nvidia,
        "map_numa_node_to_cpu_affinity",
        lambda numa: "0-51" if numa == "0" else "52-103",
    )

    topo = NVIDIADetector().get_topology()
    assert topo is not None

    # All distinct pairs retain LINK connectivity.
    for i in range(8):
        for j in range(i + 1, 8):
            assert topo.devices_distances[i][j] == TopologyDistanceEnum.LINK

    structured = topo.to_structured_dict()
    assert structured["devices"][3]["links_count"] == 18
    assert structured["devices"][3]["links_active_count"] == 12
    assert structured["devices"][3]["degraded"] is True
    assert structured["labels"][0][1] == "NV18"
    assert structured["labels"][0][3] == "NV12"
    assert structured["labels"][3][7] == "NV12"
    assert structured["cross_cpu_pairs"] == []
    assert structured["degraded_pairs"] == [
        [0, 3],
        [1, 3],
        [2, 3],
        [3, 4],
        [3, 5],
        [3, 6],
        [3, 7],
    ]


def test_topology_pair_bridged_nvlink_preserves_cross_cpu_distances(
    fake_nvml,
    monkeypatch,
):
    bdfs = [
        "0000:10:00.0",
        "0000:11:00.0",
        "0000:80:00.0",
        "0000:81:00.0",
    ]
    fake_devices = [
        _FakeDevice(
            uuid="GPU-0",
            name="NVIDIA A100-PCIE-80GB",
            minor_number=0,
            bdf=bdfs[0],
            numa="0",
            nvlink_count=4,
            nvlink_links=_p2p_links(bdfs[1].upper(), 4),
        ),
        _FakeDevice(
            uuid="GPU-1",
            name="NVIDIA A100-PCIE-80GB",
            minor_number=1,
            bdf=bdfs[1],
            numa="0",
            nvlink_count=4,
            nvlink_links=_p2p_links(bdfs[0].upper(), 4),
        ),
        _FakeDevice(
            uuid="GPU-2",
            name="NVIDIA A100-PCIE-80GB",
            minor_number=2,
            bdf=bdfs[2],
            numa="1",
            nvlink_count=4,
            nvlink_links=_p2p_links(bdfs[3].upper(), 4),
        ),
        _FakeDevice(
            uuid="GPU-3",
            name="NVIDIA A100-PCIE-80GB",
            minor_number=3,
            bdf=bdfs[3],
            numa="1",
            nvlink_count=4,
            nvlink_links=_p2p_links(bdfs[2].upper(), 4),
        ),
    ]
    fake_nvml(fake_devices)
    monkeypatch.setattr(
        nvidia,
        "get_numa_node_by_bdf",
        lambda bdf: next(
            (d.numa for d in fake_devices if d.bdf.lower() == bdf.lower()),
            "",
        ),
    )
    monkeypatch.setattr(
        nvidia,
        "map_numa_node_to_cpu_affinity",
        lambda numa: "0-31" if numa == "0" else "32-63",
    )

    topo = NVIDIADetector().get_topology()
    assert topo is not None

    assert topo.devices_distances[0][1] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[1][0] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[2][3] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[3][2] == TopologyDistanceEnum.LINK
    for i in (0, 1):
        for j in (2, 3):
            assert topo.devices_distances[i][j] == TopologyDistanceEnum.SYS
            assert topo.devices_distances[j][i] == TopologyDistanceEnum.SYS

    structured = topo.to_structured_dict()
    assert structured["labels"] == [
        ["SELF", "NV4", "SYS", "SYS"],
        ["NV4", "SELF", "SYS", "SYS"],
        ["SYS", "SYS", "SELF", "NV4"],
        ["SYS", "SYS", "NV4", "SELF"],
    ]
    assert structured["tiers"] == [
        ["self", "fast", "cross_cpu", "cross_cpu"],
        ["fast", "self", "cross_cpu", "cross_cpu"],
        ["cross_cpu", "cross_cpu", "self", "fast"],
        ["cross_cpu", "cross_cpu", "fast", "self"],
    ]
    assert structured["cross_cpu_pairs"] == [[0, 2], [0, 3], [1, 2], [1, 3]]
    assert structured["degraded_pairs"] == []


def test_topology_nvlink_remote_query_not_supported_falls_back_safely(
    fake_nvml,
    monkeypatch,
):
    fake_devices = [
        _FakeDevice(
            uuid="GPU-0",
            minor_number=0,
            bdf="0000:10:00.0",
            numa="0",
            nvlink_count=12,
            nvlink_links=_nvswitch_links(12),
        ),
        _FakeDevice(
            uuid="GPU-1",
            minor_number=1,
            bdf="0000:11:00.0",
            numa="0",
            nvlink_count=12,
            nvlink_links=_nvswitch_links(12),
        ),
        _FakeDevice(
            uuid="GPU-2",
            minor_number=2,
            bdf="0000:80:00.0",
            numa="1",
            nvlink_count=12,
            nvlink_links={},
        ),
    ]
    fake_nvml(
        fake_devices,
        nvlink_remote_type_supported=False,
        nvlink_remote_pci_supported=False,
    )
    monkeypatch.setattr(
        nvidia,
        "get_numa_node_by_bdf",
        lambda bdf: next(
            (d.numa for d in fake_devices if d.bdf.lower() == bdf.lower()),
            "",
        ),
    )
    monkeypatch.setattr(
        nvidia,
        "map_numa_node_to_cpu_affinity",
        lambda numa: "0-31" if numa == "0" else "32-63",
    )

    topo = NVIDIADetector().get_topology()
    assert topo is not None

    assert topo.devices_distances[0][1] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.SYS
    assert topo.devices_distances[1][2] == TopologyDistanceEnum.SYS

    structured = topo.to_structured_dict()
    assert structured["devices"][2]["degraded"] is True
    assert structured["labels"][0][1] == "NV12"
    assert structured["labels"][0][2] == "SYS"
    assert structured["degraded_pairs"] == [[0, 2], [1, 2]]


def test_topology_mig_sliced_devices_carry_physical_bdf_and_parent_uuid(
    fake_nvml,
    monkeypatch,
):
    fake_devices = [
        _mig_card(
            uuid="GPU-PHYS-0",
            minor_number=0,
            bdf="0000:00:0A.0",
            numa="0",
            nvlink_count=18,
            nvlink_links=_nvswitch_links(18),
            mig_devices=[
                _FakeMigDevice(uuid="MIG-0-0", gpu_instance_id=1),
                _FakeMigDevice(uuid="MIG-0-1", gpu_instance_id=2),
            ],
        ),
        _FakeDevice(
            uuid="GPU-PHYS-1",
            name="NVIDIA A100-SXM4-40GB",
            minor_number=1,
            bdf="0000:00:0B.0",
            numa="0",
            nvlink_count=18,
            nvlink_links=_nvswitch_links(18),
        ),
    ]
    fake_nvml(fake_devices)
    monkeypatch.setattr(
        nvidia,
        "get_numa_node_by_bdf",
        lambda _bdf: "0",
    )
    monkeypatch.setattr(
        nvidia,
        "map_numa_node_to_cpu_affinity",
        lambda _numa: "0-63",
    )

    det = NVIDIADetector()
    info = det.detect_info()
    assert info is not None
    assert info[0].appendix["mig_devices"][0]["appendix"]["parent_uuid"] == "GPU-PHYS-0"

    expanded = expand_mig_devices(info)
    # Also verify fallback resolution when caller omits parent_uuid on a sliced Device.
    expanded[1].appendix.pop("parent_uuid", None)

    topo = det.get_topology(expanded)
    assert topo is not None
    # Two MIG slices on the same physical card must remain SELF, not LINK.
    assert topo.devices_distances[0][1] == TopologyDistanceEnum.SELF
    assert topo.devices_distances[1][0] == TopologyDistanceEnum.SELF
    assert topo.devices_distances[0][2] == TopologyDistanceEnum.LINK
    assert topo.devices_distances[1][2] == TopologyDistanceEnum.LINK

    structured = topo.to_structured_dict()
    assert structured["devices"][0]["uuid"] == "MIG-0-0"
    assert structured["devices"][0]["bdf"] == "0000:00:0a.0"
    assert structured["devices"][0]["parent_uuid"] == "GPU-PHYS-0"
    assert structured["devices"][1]["uuid"] == "MIG-0-1"
    assert structured["devices"][1]["bdf"] == "0000:00:0a.0"
    assert structured["devices"][1]["parent_uuid"] == "GPU-PHYS-0"
    assert structured["devices"][2]["uuid"] == "GPU-PHYS-1"
    assert structured["devices"][2]["bdf"] == "0000:00:0b.0"
    assert structured["devices"][2]["parent_uuid"] is None
    assert structured["labels"] == [
        ["SELF", "SELF", "NV18"],
        ["SELF", "SELF", "NV18"],
        ["NV18", "NV18", "SELF"],
    ]


def test_topology_total_nvlink_state_error_omits_link_state(fake_nvml, monkeypatch):
    fake_devices = [
        _FakeDevice(
            uuid="GPU-0",
            minor_number=0,
            bdf="0000:10:00.0",
            numa="0",
            nvlink_count=18,
            nvlink_state_error_lanes=set(range(18)),
        ),
        _FakeDevice(
            uuid="GPU-1",
            minor_number=1,
            bdf="0000:11:00.0",
            numa="0",
            nvlink_count=18,
            nvlink_links=_nvswitch_links(18),
        ),
    ]
    fake_nvml(fake_devices)
    monkeypatch.setattr(nvidia, "get_numa_node_by_bdf", lambda _bdf: "0")
    monkeypatch.setattr(nvidia, "map_numa_node_to_cpu_affinity", lambda _n: "0-31")

    topo = NVIDIADetector().get_topology()
    assert topo is not None
    assert "links_count" not in topo.appendices[0]
    assert topo.devices_distances[0][1] == TopologyDistanceEnum.PHB

    structured = topo.to_structured_dict()
    assert structured["devices"][0]["links_count"] is None
    assert structured["devices"][0]["links_active_count"] is None
    assert structured["devices"][0]["degraded"] is False
    assert structured["degraded_pairs"] == []


def test_topology_32bit_pci_domain_invalid_bdf_and_sliced_parent_uuid_fallback(
    fake_nvml,
    monkeypatch,
):
    fake_devices = [
        _FakeDevice(
            uuid="GPU-0",
            minor_number=0,
            bdf="00010000:00:00.0",
            numa="0",
            nvlink_count=4,
            nvlink_links=_p2p_links("00010000:01:00.0", 4),
        ),
        _FakeDevice(
            uuid="GPU-1",
            minor_number=1,
            bdf="00010000:01:00.0",
            numa="0",
            nvlink_count=4,
            nvlink_links=_p2p_links("00010000:00:00.0", 4),
        ),
    ]
    fake = fake_nvml(fake_devices)
    monkeypatch.setattr(nvidia, "map_numa_node_to_cpu_affinity", lambda _n: "0-31")

    # Pass a sliced device without bdf (only parent_uuid) and a whole device with 32-bit BDF.
    input_devices = [
        Device(
            manufacturer=ManufacturerEnum.NVIDIA,
            index=10,
            name="1g.10gb",
            uuid="MIG-0-0",
            appendix={"sliced": True, "parent_uuid": "GPU-0", "bdf": "N/A"},
        ),
        Device(
            manufacturer=ManufacturerEnum.NVIDIA,
            index=1,
            name="NVIDIA H100",
            uuid="GPU-1",
            appendix={"bdf": "00010000:01:00.0"},
        ),
    ]
    # Also make nvmlDeviceGetPciInfo expose 32-byte busId with truncated busIdLegacy.
    monkeypatch.setattr(
        fake,
        "nvmlDeviceGetPciInfo",
        lambda h: SimpleNamespace(busId=h.bdf, busIdLegacy=h.bdf[:15]),
    )

    topo = NVIDIADetector().get_topology(input_devices)
    assert topo is not None
    assert "nvmlDeviceGetHandleByPciBusId" not in fake.calls
    assert topo.devices_distances[0][1] == TopologyDistanceEnum.LINK
    structured = topo.to_structured_dict()
    assert structured["devices"][0]["bdf"] == "10000:00:00.0"
    assert structured["devices"][0]["parent_uuid"] == "GPU-0"
    assert structured["devices"][1]["bdf"] == "10000:01:00.0"
    assert structured["labels"][0][1] == "NV4"


# --------------------------------------------------------------------------- #
# The hardware paths, exercised only where a driver exists.                   #
# --------------------------------------------------------------------------- #
