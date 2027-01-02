from __future__ import annotations as __future_annotations__

import contextlib
import os
from ctypes import (
    CDLL,
    POINTER,
    RTLD_LOCAL,
    Structure,
    byref,
    c_char,
    c_char_p,
    c_int,
    c_uint,
    c_ulonglong,
    create_string_buffer,
)
from pathlib import Path
from threading import Lock

from gpustack_runtime import envs

from ..__utils__ import clone_exception

BRML_VALUE_NOT_AVAILABLE = -1

BRML_DEVICE_PCI_BUS_ID_BUFFER_SIZE = 32
BRML_DEVICE_UUID_BUFFER_SIZE = 80
BRML_DEVICE_SERIAL_BUFFER_SIZE = 32
BRML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE = 80
BRML_DEVICE_NAME_BUFFER_SIZE = 64

# Return codes from Biren BRML brml.h plus synthetic loader codes.
BRML_SUCCESS = 0
BRML_ERROR_UNINITIALIZED = 1
BRML_ERROR_INVALID_ARGUMENT = 2
BRML_ERROR_NOT_SUPPORTED = 3
BRML_ERROR_NO_PERMISSION = 4
BRML_ERROR_NOT_FOUND = 5
BRML_ERROR_INSUFFICIENT_SIZE = 6
BRML_ERROR_DRIVER_NOT_LOADED = 7
BRML_ERROR_TIMEOUT = 8
BRML_ERROR_UNEXPECTED_DATA = 9
BRML_ERROR_UNEXPECTED_SIZE = 10
BRML_ERROR_NO_DATA = 11
BRML_ERROR_INSUFFICIENT_RESOURCES = 12
BRML_ERROR_FILE_ERROR = 13
BRML_ERROR_INTERRUPT = 14
BRML_ERROR_BUSY = 15
BRML_ERROR_DRIVER_VERSION_MISMATCH = 16
BRML_ERROR_IN_USE = 17
BRML_ERROR_UNKNOWN = 0xFF
BRML_ERROR_FUNCTION_NOT_FOUND = -999
BRML_ERROR_LIBRARY_NOT_FOUND = -1000

# Temperature sensors (brmlTemperatureSensors_t).
BRML_TEMPERATURE_GPU = 0
BRML_TEMPERATURE_MEMORY = 1
BRML_TEMPERATURE_SPC = 2
BRML_TEMPERATURE_BOARD_SENSOR0 = 3
BRML_TEMPERATURE_BOARD_SENSOR1 = 4
BRML_TEMPERATURE_BOARD_SENSOR2 = 5
BRML_TEMPERATURE_BOARD_SENSOR3 = 6
BRML_TEMPERATURE_DIODE_SENSOR0 = 7
BRML_TEMPERATURE_DIODE_SENSOR1 = 8
BRML_TEMPERATURE_DIODE_SENSOR2 = 9
BRML_TEMPERATURE_DIODE_SENSOR3 = 10
BRML_TEMPERATURE_COUNT = 11

# Health status enum (brmlGpuHealthStatus_t).
BRML_HEALTH_STATUS_OK = 0
BRML_HEALTH_STATUS_WARNING = 1
BRML_HEALTH_STATUS_CRITICAL_WARNING = 2
BRML_HEALTH_STATUS_ERROR = 3

_ERROR_STRINGS = {
    BRML_SUCCESS: "SUCCESS",
    BRML_ERROR_UNINITIALIZED: "UNINITIALIZED",
    BRML_ERROR_INVALID_ARGUMENT: "INVALID_ARGUMENT",
    BRML_ERROR_NOT_SUPPORTED: "NOT_SUPPORTED",
    BRML_ERROR_NO_PERMISSION: "NO_PERMISSION",
    BRML_ERROR_NOT_FOUND: "NOT_FOUND",
    BRML_ERROR_INSUFFICIENT_SIZE: "INSUFFICIENT_SIZE",
    BRML_ERROR_DRIVER_NOT_LOADED: "DRIVER_NOT_LOADED",
    BRML_ERROR_TIMEOUT: "TIMEOUT",
    BRML_ERROR_UNEXPECTED_DATA: "UNEXPECTED_DATA",
    BRML_ERROR_UNEXPECTED_SIZE: "UNEXPECTED_SIZE",
    BRML_ERROR_NO_DATA: "NO_DATA",
    BRML_ERROR_INSUFFICIENT_RESOURCES: "INSUFFICIENT_RESOURCES",
    BRML_ERROR_FILE_ERROR: "FILE_ERROR",
    BRML_ERROR_INTERRUPT: "INTERRUPT",
    BRML_ERROR_BUSY: "BUSY",
    BRML_ERROR_DRIVER_VERSION_MISMATCH: "DRIVER_VERSION_MISMATCH",
    BRML_ERROR_IN_USE: "IN_USE",
    BRML_ERROR_UNKNOWN: "UNKNOWN",
    BRML_ERROR_FUNCTION_NOT_FOUND: "FUNCTION_NOT_FOUND",
    BRML_ERROR_LIBRARY_NOT_FOUND: "LIBRARY_NOT_FOUND",
}


class BRMLError(Exception):
    def __init__(self, value: int):
        self.value = value
        super().__init__(value)

    def __str__(self) -> str:
        return _ERROR_STRINGS.get(self.value, f"Unknown BRML error {self.value}")


class c_brmlDevice_t(Structure):
    pass


brmlDevice_t = POINTER(c_brmlDevice_t)


class c_brmlPciInfo_t(Structure):
    _fields_ = [
        ("domain", c_uint),
        ("bus", c_uint),
        ("device", c_uint),
        ("function", c_uint),
        ("pciDeviceId", c_uint),
        ("pciSubSystemId", c_uint),
        ("busId", c_char * BRML_DEVICE_PCI_BUS_ID_BUFFER_SIZE),
    ]


class c_brmlUtilization_t(Structure):
    _fields_ = [
        ("gpu", c_uint),
        ("memory", c_uint),
    ]


class c_brmlMemory_t(Structure):
    _fields_ = [
        ("total", c_ulonglong),
        ("free", c_ulonglong),
        ("used", c_ulonglong),
    ]


class c_brmlGPUInfo_t(Structure):
    # brml.h uses 96-byte fixed arrays for all four fields.
    _fields_ = [
        ("name", c_char * 96),
        ("id", c_char * 96),
        ("serial", c_char * 96),
        ("board_id", c_char * 96),
    ]


_lib = None
_lib_load_lock = Lock()
_lib_load_exception: Exception | None = None
_lib_initialized = False
_lib_init_lock = Lock()
_lib_init_exception: Exception | None = None


def _resolve_library_paths() -> list[str]:
    paths: list[str] = []
    override = os.getenv("BRML_LIB_PATH", "").strip()
    if override:
        override_path = Path(override)
        if override_path.is_dir():
            paths.append(str(override_path / "libbiren-ml.so.1"))
            paths.append(str(override_path / "libbiren-ml.so"))
        else:
            paths.append(override)

    paths.extend(
        [
            "/usr/local/birensupa/driver/biren-smi/lib/libbiren-ml.so.1",
            "libbiren-ml.so.1",
            "libbiren-ml.so",
        ],
    )

    if envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT:
        host_root = envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT.rstrip("/")
        paths.extend(
            [
                f"{host_root}/usr/local/birensupa/driver/biren-smi/lib/libbiren-ml.so.1",
                f"{host_root}/usr/lib/libbiren-ml.so.1",
                f"{host_root}/usr/lib64/libbiren-ml.so.1",
            ],
        )

    return paths


def _load_library():
    global _lib, _lib_load_exception
    if _lib is not None:
        return _lib
    if _lib_load_exception is not None:
        raise clone_exception(_lib_load_exception) from None
    with _lib_load_lock:
        if _lib is not None:
            return _lib
        if _lib_load_exception is not None:
            raise clone_exception(_lib_load_exception) from None
        for path in _resolve_library_paths():
            try:
                _lib = CDLL(path, mode=RTLD_LOCAL)
            except OSError:
                continue
            else:
                return _lib
        _lib_load_exception = BRMLError(BRML_ERROR_LIBRARY_NOT_FOUND)
        raise clone_exception(_lib_load_exception) from None


def _get_function(name: str):
    try:
        return getattr(_load_library(), name)
    except AttributeError as e:
        raise BRMLError(BRML_ERROR_FUNCTION_NOT_FOUND) from e


def _set_func_signature(fn, argtypes, restype) -> None:
    if hasattr(fn, "argtypes"):
        with contextlib.suppress(AttributeError, TypeError):
            fn.argtypes = argtypes
    if hasattr(fn, "restype"):
        with contextlib.suppress(AttributeError, TypeError):
            fn.restype = restype


def _check_return(result: int) -> None:
    if result != BRML_SUCCESS:
        raise BRMLError(result)


def brmlInit() -> None:
    global _lib_initialized, _lib_init_exception
    if _lib_initialized:
        if _lib_init_exception is not None:
            raise clone_exception(_lib_init_exception) from None
        return
    with _lib_init_lock:
        if _lib_initialized:
            if _lib_init_exception is not None:
                raise clone_exception(_lib_init_exception) from None
            return
        try:
            fn = _get_function("brmlInit")
            _set_func_signature(fn, [], c_int)
            _check_return(fn())
        except Exception as exc:
            _lib_init_exception = exc
            _lib_initialized = True
            raise clone_exception(exc) from None
        _lib_initialized = True


def brmlShutdown() -> None:
    global _lib_initialized, _lib_init_exception
    with _lib_init_lock:
        if not _lib_initialized:
            return
        if _lib_init_exception is not None:
            _lib_initialized = False
            _lib_init_exception = None
            return
        fn = _get_function("brmlShutdown")
        _set_func_signature(fn, [], c_int)
        _check_return(fn())
        _lib_initialized = False
        _lib_init_exception = None


def brmlErrorString(result: int) -> str:
    fn = _get_function("brmlErrorString")
    _set_func_signature(fn, [c_int], c_char_p)
    ret = fn(result)
    if isinstance(ret, bytes):
        decoded = ret.decode("utf-8", errors="replace")
        if decoded:
            return decoded
    elif isinstance(ret, str) and ret:
        return ret
    return _ERROR_STRINGS.get(result, f"Unknown BRML error {result}")


def brmlSystemGetDriverVersion() -> str:
    version = create_string_buffer(BRML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE)
    fn = _get_function("brmlSystemGetDriverVersion")
    _set_func_signature(fn, [c_char_p, c_uint], c_int)
    _check_return(fn(version, len(version)))
    return version.value.decode("utf-8", errors="replace")


def brmlDeviceGetCount() -> int:
    count = c_uint()
    fn = _get_function("brmlDeviceGetCount")
    _set_func_signature(fn, [POINTER(c_uint)], c_int)
    _check_return(fn(byref(count)))
    return count.value


def brmlDeviceGetHandleByIndex(index: int) -> brmlDevice_t:
    device = brmlDevice_t()
    fn = _get_function("brmlDeviceGetHandleByIndex")
    _set_func_signature(fn, [c_uint, POINTER(brmlDevice_t)], c_int)
    _check_return(fn(index, byref(device)))
    return device


def brmlDeviceGetGpuInfo(device: brmlDevice_t) -> c_brmlGPUInfo_t:
    info = c_brmlGPUInfo_t()
    fn = _get_function("brmlDeviceGetGpuInfo")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_brmlGPUInfo_t)], c_int)
    _check_return(fn(device, byref(info)))
    return info


def brmlDeviceGetUUID(device: brmlDevice_t) -> str:
    uuid = create_string_buffer(BRML_DEVICE_UUID_BUFFER_SIZE)
    fn = _get_function("brmlDeviceGetUUID")
    _set_func_signature(fn, [brmlDevice_t, c_char_p, c_uint], c_int)
    _check_return(fn(device, uuid, len(uuid)))
    return uuid.value.decode("utf-8", errors="replace")


def brmlDeviceGetPciInfo(device: brmlDevice_t) -> c_brmlPciInfo_t:
    pci = c_brmlPciInfo_t()
    fn = _get_function("brmlDeviceGetPciInfo")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_brmlPciInfo_t)], c_int)
    _check_return(fn(device, byref(pci)))
    return pci


def brmlDeviceGetNodeId(device: brmlDevice_t) -> int:
    node_id = c_uint()
    fn = _get_function("brmlDeviceGetNodeId")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_uint)], c_int)
    _check_return(fn(device, byref(node_id)))
    return node_id.value


def brmlDeviceGetMinorNumber(device: brmlDevice_t) -> int:
    minor = c_uint()
    fn = _get_function("brmlDeviceGetMinorNumber")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_uint)], c_int)
    _check_return(fn(device, byref(minor)))
    return minor.value


def brmlDeviceGetMemoryInfo(device: brmlDevice_t) -> c_brmlMemory_t:
    memory = c_brmlMemory_t()
    fn = _get_function("brmlDeviceGetMemoryInfo")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_brmlMemory_t)], c_int)
    _check_return(fn(device, byref(memory)))
    return memory


def brmlDeviceGetUtilizationRates(device: brmlDevice_t) -> c_brmlUtilization_t:
    utilization = c_brmlUtilization_t()
    fn = _get_function("brmlDeviceGetUtilizationRates")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_brmlUtilization_t)], c_int)
    _check_return(fn(device, byref(utilization)))
    return utilization


def brmlDeviceGetTemperature(
    device: brmlDevice_t,
    sensor: int = BRML_TEMPERATURE_GPU,
) -> int:
    temperature = c_uint()
    fn = _get_function("brmlDeviceGetTemperature")
    _set_func_signature(fn, [brmlDevice_t, c_int, POINTER(c_uint)], c_int)
    _check_return(fn(device, sensor, byref(temperature)))
    return temperature.value


def brmlDeviceGetPowerUsage(device: brmlDevice_t) -> int:
    power = c_uint()
    fn = _get_function("brmlDeviceGetPowerUsage")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_uint)], c_int)
    _check_return(fn(device, byref(power)))
    return power.value


def brmlDeviceGetHealthStatus(device: brmlDevice_t) -> int:
    status = c_int()
    fn = _get_function("brmlDeviceGetHealthStatus")
    _set_func_signature(fn, [brmlDevice_t, POINTER(c_int)], c_int)
    _check_return(fn(device, byref(status)))
    return status.value
