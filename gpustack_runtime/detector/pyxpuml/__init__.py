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

XPUML_VALUE_NOT_AVAILABLE = -1

XPUML_DEVICE_PCI_BUS_ID_BUFFER_SIZE = 32
XPUML_DEVICE_UUID_BUFFER_SIZE = 96
XPUML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE = 80
XPUML_DEVICE_NAME_BUFFER_SIZE = 96
XPUML_DEVICE_MAX_PROCESS_COUNT = 100

XPUML_SUCCESS = 0
XPUML_ERROR_UNINITIALIZED = 1
XPUML_ERROR_INVALID_ARGUMENT = 2
XPUML_ERROR_NOT_SUPPORTED = 3
XPUML_ERROR_NO_PERMISSION = 4
XPUML_ERROR_ALREADY_INITIALIZED = 5
XPUML_ERROR_NOT_FOUND = 6
XPUML_ERROR_INSUFFICIENT_SIZE = 7
XPUML_ERROR_INSUFFICIENT_POWER = 8
XPUML_ERROR_DRIVER_NOT_LOADED = 9
XPUML_ERROR_TIMEOUT = 10
XPUML_ERROR_IRQ_ISSUE = 11
XPUML_ERROR_LIBRARY_NOT_FOUND = 12
XPUML_ERROR_FUNCTION_NOT_FOUND = 13
XPUML_ERROR_CORRUPTED_INFOROM = 14
XPUML_ERROR_XPU_IS_LOST = 15
XPUML_ERROR_RESET_REQUIRED = 16
XPUML_ERROR_OPERATING_SYSTEM = 17
XPUML_ERROR_LIB_RM_VERSION_MISMATCH = 18
XPUML_ERROR_IN_USE = 19
XPUML_ERROR_MEMORY = 20
XPUML_ERROR_NO_DATA = 21
XPUML_ERROR_VXPU_ECC_NOT_SUPPORTED = 22
XPUML_ERROR_INSUFFICIENT_RESOURCES = 23
XPUML_ERROR_FREQ_NOT_SUPPORTED = 24
XPUML_ERROR_UNKNOWN = 999

XPUML_TEMPERATURE_XPU = 0
XPUML_TEMPERATURE_COUNT = 1

XPUML_MEMORY_ERROR_TYPE_CORRECTED = 0
XPUML_MEMORY_ERROR_TYPE_UNCORRECTED = 1
XPUML_MEMORY_ERROR_TYPE_COUNT = 2

XPUML_VOLATILE_ECC = 0
XPUML_AGGREGATE_ECC = 1
XPUML_ECC_COUNTER_TYPE_COUNT = 2

XPUML_DEVICE_STATE_UNUSED = 0
XPUML_DEVICE_STATE_RUNNING = 201
XPUML_DEVICE_STATE_IN_RESET = 205
XPUML_DEVICE_STATE_ERROR = 207
XPUML_DEVICE_STATE_IN_EXCEPTION = 208

_ERROR_STRINGS = {
    XPUML_SUCCESS: "Success",
    XPUML_ERROR_UNINITIALIZED: "Uninitialized",
    XPUML_ERROR_INVALID_ARGUMENT: "Invalid Argument",
    XPUML_ERROR_NOT_SUPPORTED: "Not Supported",
    XPUML_ERROR_NO_PERMISSION: "Insufficient Permissions",
    XPUML_ERROR_ALREADY_INITIALIZED: "Already Initialized",
    XPUML_ERROR_NOT_FOUND: "Not Found",
    XPUML_ERROR_INSUFFICIENT_SIZE: "Insufficient Size",
    XPUML_ERROR_INSUFFICIENT_POWER: "Insufficient External Power",
    XPUML_ERROR_DRIVER_NOT_LOADED: "Driver Not Loaded",
    XPUML_ERROR_TIMEOUT: "Timeout",
    XPUML_ERROR_IRQ_ISSUE: "Interrupt Request Issue",
    XPUML_ERROR_LIBRARY_NOT_FOUND: "XPUML Shared Library Not Found",
    XPUML_ERROR_FUNCTION_NOT_FOUND: "Function Not Found",
    XPUML_ERROR_CORRUPTED_INFOROM: "Corrupted infoROM",
    XPUML_ERROR_XPU_IS_LOST: "XPU is lost",
    XPUML_ERROR_RESET_REQUIRED: "XPU requires reset",
    XPUML_ERROR_OPERATING_SYSTEM: "Operating System Error",
    XPUML_ERROR_LIB_RM_VERSION_MISMATCH: "Driver/Library Version Mismatch",
    XPUML_ERROR_IN_USE: "In Use",
    XPUML_ERROR_MEMORY: "Insufficient Memory",
    XPUML_ERROR_NO_DATA: "No Data",
    XPUML_ERROR_VXPU_ECC_NOT_SUPPORTED: "vXPU ECC Not Supported",
    XPUML_ERROR_INSUFFICIENT_RESOURCES: "Insufficient Resources",
    XPUML_ERROR_FREQ_NOT_SUPPORTED: "Frequency Not Supported",
    XPUML_ERROR_UNKNOWN: "Unknown Error",
}

_DEFAULT_LIB_PATHS = (
    "/usr/local/xpu/so/libxpuml.so.1",
    "/usr/local/xpu/lib64/libxpuml.so.1",
    "libxpuml.so.1",
    "libxpuml.so",
)

_MAX_PROCESS_RETRIES = 4


class c_xpumlDevice_t(Structure):
    pass


xpumlDevice_t = POINTER(c_xpumlDevice_t)


class c_xpumlPciInfo_t(Structure):
    _fields_ = [
        ("domain", c_uint),
        ("bus", c_uint),
        ("device", c_uint),
        ("function", c_uint),
        ("pciDeviceId", c_uint),
        ("pciSubSystemId", c_uint),
        ("busId", c_char * XPUML_DEVICE_PCI_BUS_ID_BUFFER_SIZE),
        ("reserved", c_ulonglong * 9),
    ]


class c_xpumlUtilization_t(Structure):
    _fields_ = [
        ("xpu", c_uint),
        ("memory", c_uint),
        ("decode", c_uint),
        ("encode", c_uint),
        ("image", c_uint),
        ("reserved", c_uint * 27),
    ]


class c_xpumlMemory_t(Structure):
    _fields_ = [
        ("pageSizeGlobalMemory", c_ulonglong),
        ("totalGlobalMemory", c_ulonglong),
        ("freeGlobalMemory", c_ulonglong),
        ("usedGlobalMemory", c_ulonglong),
        ("pageSizeL3Memory", c_ulonglong),
        ("totalL3Memory", c_ulonglong),
        ("freeL3Memory", c_ulonglong),
        ("usedL3Memory", c_ulonglong),
        ("reserved", c_ulonglong * 8),
    ]


class c_xpumlProcessInfo_t(Structure):
    _fields_ = [
        ("pid", c_uint),
        ("usedGlobalMemory", c_ulonglong),
        ("usedL3Memory", c_ulonglong),
        ("root_ns_pid", c_uint),
        ("reserved_u32", c_uint),
        ("reserved", c_ulonglong * 12),
    ]


def _set_func_signature(fn, argtypes, restype) -> None:
    if hasattr(fn, "argtypes"):
        with contextlib.suppress(AttributeError, TypeError):
            fn.argtypes = argtypes
    if hasattr(fn, "restype"):
        with contextlib.suppress(AttributeError, TypeError):
            fn.restype = restype


def _decode_c_str(raw: bytes | str | None) -> str:
    if raw is None:
        return ""
    if isinstance(raw, bytes):
        return raw.decode(errors="replace")
    return raw


class XPUMLError(Exception):
    def __init__(self, value: int):
        self.value = value
        super().__init__(value)

    def __str__(self) -> str:
        if _lib is not None:
            fn = getattr(_lib, "xpumlErrorString", None)
            if fn is not None:
                try:
                    _set_func_signature(fn, [c_int], c_char_p)
                    msg = _decode_c_str(fn(self.value))
                    if msg:
                        return msg
                except Exception:
                    pass
        return _ERROR_STRINGS.get(self.value, f"Unknown XPUML error {self.value}")


_lib = None
_lib_load_lock = Lock()
_lib_load_exception: BaseException | None = None
_lib_initialized = False
_lib_init_lock = Lock()
_lib_init_exception: BaseException | None = None


def _resolve_library_paths() -> list[str]:
    paths: list[str] = []
    override = os.getenv("XPUML_LIB_PATH", "").strip()
    if override:
        override_path = Path(override)
        if override_path.is_dir():
            paths.extend(
                [
                    str(override_path / "libxpuml.so.1"),
                    str(override_path / "libxpuml.so"),
                ],
            )
        else:
            paths.append(override)
    paths.extend(_DEFAULT_LIB_PATHS)
    if envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT:
        host_root = envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT.rstrip("/")
        paths.extend(
            [
                f"{host_root}/usr/local/xpu/so/libxpuml.so.1",
                f"{host_root}/usr/lib/libxpuml.so.1",
                f"{host_root}/usr/lib64/libxpuml.so.1",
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
        last_exc: OSError | None = None
        for path in _resolve_library_paths():
            try:
                _lib = CDLL(path, mode=RTLD_LOCAL)
                return _lib
            except OSError as e:
                last_exc = e
        exc = XPUMLError(XPUML_ERROR_LIBRARY_NOT_FOUND)
        _lib_load_exception = exc
        if last_exc is not None:
            raise clone_exception(exc) from last_exc
        raise clone_exception(exc) from None


def _get_function(name: str):
    try:
        return getattr(_load_library(), name)
    except AttributeError as e:
        raise XPUMLError(XPUML_ERROR_FUNCTION_NOT_FOUND) from e


def _check_return(result: int) -> None:
    if result != XPUML_SUCCESS:
        raise XPUMLError(result)


def xpumlInit() -> None:
    global _lib_initialized, _lib_init_exception
    if _lib_init_exception is not None:
        raise clone_exception(_lib_init_exception) from None
    if _lib_initialized:
        return
    with _lib_init_lock:
        if _lib_init_exception is not None:
            raise clone_exception(_lib_init_exception) from None
        if _lib_initialized:
            return
        try:
            fn = _get_function("xpumlInit")
            _set_func_signature(fn, [], c_int)
            ret = fn()
            if ret not in (XPUML_SUCCESS, XPUML_ERROR_ALREADY_INITIALIZED):
                _check_return(ret)
        except Exception as e:
            _lib_init_exception = e
            raise clone_exception(e) from None
        _lib_initialized = True


def xpumlShutdown() -> None:
    global _lib_initialized
    with _lib_init_lock:
        if not _lib_initialized:
            return
        fn = _get_function("xpumlShutdown")
        _set_func_signature(fn, [], c_int)
        _check_return(fn())
        _lib_initialized = False


def xpumlErrorString(result: int) -> str:
    fn = _get_function("xpumlErrorString")
    _set_func_signature(fn, [c_int], c_char_p)
    msg = _decode_c_str(fn(result))
    if msg:
        return msg
    return _ERROR_STRINGS.get(result, f"Unknown XPUML error {result}")


def xpumlSystemGetDriverVersion() -> str:
    version = create_string_buffer(XPUML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE)
    fn = _get_function("xpumlSystemGetDriverVersion")
    _set_func_signature(fn, [c_char_p, c_uint], c_int)
    _check_return(fn(version, len(version)))
    return version.value.decode(errors="replace")


def xpumlDeviceGetCount() -> int:
    count = c_uint()
    fn = _get_function("xpumlDeviceGetCount")
    _set_func_signature(fn, [POINTER(c_uint)], c_int)
    _check_return(fn(byref(count)))
    return count.value


def xpumlDeviceGetHandleByIndex(index: int) -> xpumlDevice_t:
    device = xpumlDevice_t()
    fn = _get_function("xpumlDeviceGetHandleByIndex")
    _set_func_signature(fn, [c_uint, POINTER(xpumlDevice_t)], c_int)
    _check_return(fn(index, byref(device)))
    return device


def xpumlDeviceGetName(device: xpumlDevice_t) -> str:
    name = create_string_buffer(XPUML_DEVICE_NAME_BUFFER_SIZE)
    fn = _get_function("xpumlDeviceGetName")
    _set_func_signature(fn, [xpumlDevice_t, c_char_p, c_uint], c_int)
    _check_return(fn(device, name, len(name)))
    return name.value.decode(errors="replace")


def xpumlDeviceGetUUID(device: xpumlDevice_t) -> str:
    uuid = create_string_buffer(XPUML_DEVICE_UUID_BUFFER_SIZE)
    fn = _get_function("xpumlDeviceGetUUID")
    _set_func_signature(fn, [xpumlDevice_t, c_char_p, c_uint], c_int)
    _check_return(fn(device, uuid, len(uuid)))
    return uuid.value.decode(errors="replace")


def xpumlDeviceGetMinorNumber(device: xpumlDevice_t) -> int:
    minor = c_uint()
    fn = _get_function("xpumlDeviceGetMinorNumber")
    _set_func_signature(fn, [xpumlDevice_t, POINTER(c_uint)], c_int)
    _check_return(fn(device, byref(minor)))
    return minor.value


def xpumlDeviceGetPciInfo(device: xpumlDevice_t) -> c_xpumlPciInfo_t:
    pci = c_xpumlPciInfo_t()
    fn = _get_function("xpumlDeviceGetPciInfo")
    _set_func_signature(fn, [xpumlDevice_t, POINTER(c_xpumlPciInfo_t)], c_int)
    _check_return(fn(device, byref(pci)))
    return pci


def xpumlDeviceGetMemoryInfo(device: xpumlDevice_t) -> c_xpumlMemory_t:
    memory = c_xpumlMemory_t()
    fn = _get_function("xpumlDeviceGetMemoryInfo")
    _set_func_signature(fn, [xpumlDevice_t, POINTER(c_xpumlMemory_t)], c_int)
    _check_return(fn(device, byref(memory)))
    return memory


def xpumlDeviceGetUtilizationRates(device: xpumlDevice_t) -> c_xpumlUtilization_t:
    utilization = c_xpumlUtilization_t()
    fn = _get_function("xpumlDeviceGetUtilizationRates")
    _set_func_signature(
        fn,
        [xpumlDevice_t, POINTER(c_xpumlUtilization_t)],
        c_int,
    )
    _check_return(fn(device, byref(utilization)))
    return utilization


def xpumlDeviceGetTemperature(
    device: xpumlDevice_t,
    sensor: int = XPUML_TEMPERATURE_XPU,
) -> int:
    temperature = c_uint()
    fn = _get_function("xpumlDeviceGetTemperature")
    _set_func_signature(fn, [xpumlDevice_t, c_int, POINTER(c_uint)], c_int)
    _check_return(fn(device, sensor, byref(temperature)))
    return temperature.value


def xpumlDeviceGetPowerUsage(device: xpumlDevice_t) -> int:
    power = c_uint()
    fn = _get_function("xpumlDeviceGetPowerUsage")
    _set_func_signature(fn, [xpumlDevice_t, POINTER(c_uint)], c_int)
    _check_return(fn(device, byref(power)))
    return power.value


def xpumlDeviceGetState(device: xpumlDevice_t) -> int:
    state = c_int()
    fn = _get_function("xpumlDeviceGetState")
    _set_func_signature(fn, [xpumlDevice_t, POINTER(c_int)], c_int)
    _check_return(fn(device, byref(state)))
    return state.value


def xpumlDeviceGetTotalEccErrors(
    device: xpumlDevice_t,
    error_type: int,
    counter_type: int,
) -> int:
    ecc_counts = c_ulonglong()
    fn = _get_function("xpumlDeviceGetTotalEccErrors")
    _set_func_signature(
        fn,
        [xpumlDevice_t, c_int, c_int, POINTER(c_ulonglong)],
        c_int,
    )
    _check_return(fn(device, error_type, counter_type, byref(ecc_counts)))
    return ecc_counts.value


def xpumlDeviceGetComputeRunningProcesses(
    device: xpumlDevice_t,
) -> list[c_xpumlProcessInfo_t]:
    fn = _get_function("xpumlDeviceGetComputeRunningProcesses")
    _set_func_signature(
        fn,
        [xpumlDevice_t, POINTER(c_uint), POINTER(c_xpumlProcessInfo_t)],
        c_int,
    )
    capacity = XPUML_DEVICE_MAX_PROCESS_COUNT
    for _ in range(_MAX_PROCESS_RETRIES):
        count = c_uint(capacity)
        infos = (c_xpumlProcessInfo_t * capacity)()
        ret = fn(device, byref(count), infos)
        if ret == XPUML_SUCCESS:
            actual = min(count.value, capacity)
            return [infos[i] for i in range(actual)]
        if ret != XPUML_ERROR_INSUFFICIENT_SIZE:
            _check_return(ret)
        capacity = count.value if count.value > capacity else capacity * 2
    raise XPUMLError(XPUML_ERROR_INSUFFICIENT_SIZE)
