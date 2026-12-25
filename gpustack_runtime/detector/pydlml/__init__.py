from __future__ import annotations as __future_annotations__

from ctypes import (
    CDLL,
    POINTER,
    Structure,
    byref,
    c_char,
    c_uint,
    c_uint64,
    create_string_buffer,
)
from threading import Lock

NVML_SUCCESS = 0
NVML_ERROR_UNINITIALIZED = 1
NVML_ERROR_INVALID_ARGUMENT = 2
NVML_ERROR_NOT_SUPPORTED = 3
NVML_ERROR_NO_PERMISSION = 4
NVML_ERROR_ALREADY_INITIALIZED = 5
NVML_ERROR_NOT_FOUND = 6
NVML_ERROR_INSUFFICIENT_SIZE = 7
NVML_ERROR_INSUFFICIENT_POWER = 8
NVML_ERROR_DRIVER_NOT_LOADED = 9
NVML_ERROR_TIMEOUT = 10
NVML_ERROR_IRQ_ISSUE = 11
NVML_ERROR_LIBRARY_NOT_FOUND = 12
NVML_ERROR_FUNCTION_NOT_FOUND = 13
NVML_ERROR_CORRUPTED_INFOROM = 14
NVML_ERROR_GPU_IS_LOST = 15
NVML_ERROR_RESET_REQUIRED = 16
NVML_ERROR_OPERATING_SYSTEM = 17
NVML_ERROR_LIB_RM_VERSION_MISMATCH = 18
NVML_ERROR_IN_USE = 19
NVML_ERROR_MEMORY = 20
NVML_ERROR_NO_DATA = 21
NVML_ERROR_VGPU_ECC_NOT_SUPPORTED = 22
NVML_ERROR_INSUFFICIENT_RESOURCES = 23
NVML_ERROR_FREQ_NOT_SUPPORTED = 24
NVML_ERROR_ARGUMENT_VERSION_MISMATCH = 25
NVML_ERROR_DEPRECATED = 26
NVML_ERROR_NOT_READY = 27
NVML_ERROR_GPU_NOT_FOUND = 28
NVML_ERROR_INVALID_STATE = 29
NVML_ERROR_UNKNOWN = 999

NVML_TEMPERATURE_GPU = 0

_NVML_DEVICE_PCI_BUS_ID_BUFFER_SIZE = 32
_NVML_DEVICE_PCI_BUS_ID_BUFFER_V2_SIZE = 16
_NVML_DEVICE_UUID_BUFFER_SIZE = 96
_NVML_DEVICE_NAME_BUFFER_SIZE = 96
_NVML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE = 80

_ERROR_STRINGS = {
    NVML_SUCCESS: "Success",
    NVML_ERROR_UNINITIALIZED: "Uninitialized",
    NVML_ERROR_INVALID_ARGUMENT: "Invalid Argument",
    NVML_ERROR_NOT_SUPPORTED: "Not Supported",
    NVML_ERROR_NO_PERMISSION: "Insufficient Permissions",
    NVML_ERROR_ALREADY_INITIALIZED: "Already Initialized",
    NVML_ERROR_NOT_FOUND: "Not Found",
    NVML_ERROR_INSUFFICIENT_SIZE: "Insufficient Size",
    NVML_ERROR_INSUFFICIENT_POWER: "Insufficient External Power",
    NVML_ERROR_DRIVER_NOT_LOADED: "Driver Not Loaded",
    NVML_ERROR_TIMEOUT: "Timeout",
    NVML_ERROR_IRQ_ISSUE: "Interrupt Request Issue",
    NVML_ERROR_LIBRARY_NOT_FOUND: "DLML Shared Library Not Found",
    NVML_ERROR_FUNCTION_NOT_FOUND: "Function Not Found",
    NVML_ERROR_CORRUPTED_INFOROM: "Corrupted infoROM",
    NVML_ERROR_GPU_IS_LOST: "GPU is lost",
    NVML_ERROR_RESET_REQUIRED: "GPU requires reset",
    NVML_ERROR_OPERATING_SYSTEM: "Operating System Error",
    NVML_ERROR_LIB_RM_VERSION_MISMATCH: "Driver/Library Version Mismatch",
    NVML_ERROR_IN_USE: "In Use",
    NVML_ERROR_MEMORY: "Insufficient Memory",
    NVML_ERROR_NO_DATA: "No Data",
    NVML_ERROR_VGPU_ECC_NOT_SUPPORTED: "vGPU ECC Not Supported",
    NVML_ERROR_INSUFFICIENT_RESOURCES: "Insufficient Resources",
    NVML_ERROR_FREQ_NOT_SUPPORTED: "Frequency Not Supported",
    NVML_ERROR_ARGUMENT_VERSION_MISMATCH: "Argument Version Mismatch",
    NVML_ERROR_DEPRECATED: "Deprecated",
    NVML_ERROR_NOT_READY: "Not Ready",
    NVML_ERROR_GPU_NOT_FOUND: "GPU Not Found",
    NVML_ERROR_INVALID_STATE: "Invalid State",
    NVML_ERROR_UNKNOWN: "Unknown Error",
}


class DLMLError(Exception):
    def __init__(self, value: int):
        self.value = value
        super().__init__(value)

    def __str__(self) -> str:
        return _ERROR_STRINGS.get(self.value, f"Unknown DLML error {self.value}")


class c_nvmlDevice_t(Structure):
    pass


nvmlDevice_t = POINTER(c_nvmlDevice_t)


class c_nvmlPciInfo_t(Structure):
    _fields_ = [
        ("busIdLegacy", c_char * _NVML_DEVICE_PCI_BUS_ID_BUFFER_V2_SIZE),
        ("domain", c_uint),
        ("bus", c_uint),
        ("device", c_uint),
        ("pciDeviceId", c_uint),
        ("pciSubSystemId", c_uint),
        ("busId", c_char * _NVML_DEVICE_PCI_BUS_ID_BUFFER_SIZE),
    ]


class c_nvmlMemory_t(Structure):
    _fields_ = [
        ("total", c_uint64),
        ("free", c_uint64),
        ("used", c_uint64),
    ]


class c_nvmlUtilization_t(Structure):
    _fields_ = [
        ("gpu", c_uint),
        ("memory", c_uint),
    ]


_lib = None
_lib_load_lock = Lock()
_lib_initialized = False
_lib_init_lock = Lock()


def _load_library():
    global _lib
    if _lib is None:
        with _lib_load_lock:
            if _lib is None:
                try:
                    _lib = CDLL("libdlml.so")
                except OSError as e:
                    raise DLMLError(NVML_ERROR_LIBRARY_NOT_FOUND) from e
    return _lib


def _get_function(name: str):
    try:
        return getattr(_load_library(), name)
    except AttributeError as e:
        raise DLMLError(NVML_ERROR_FUNCTION_NOT_FOUND) from e


def _check_return(result: int) -> None:
    if result != NVML_SUCCESS:
        raise DLMLError(result)


def nvmlInit() -> None:
    global _lib_initialized
    with _lib_init_lock:
        if _lib_initialized:
            return
        _check_return(_get_function("nvmlInit_v2")())
        _lib_initialized = True


def nvmlShutdown() -> None:
    global _lib_initialized
    with _lib_init_lock:
        if not _lib_initialized:
            return
        _check_return(_get_function("nvmlShutdown")())
        _lib_initialized = False


def nvmlSystemGetDriverVersion() -> str:
    version = create_string_buffer(_NVML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE)
    _check_return(
        _get_function("nvmlSystemGetDriverVersion")(version, len(version)),
    )
    return version.value.decode()


def nvmlDeviceGetCount() -> int:
    count = c_uint()
    _check_return(_get_function("nvmlDeviceGetCount_v2")(byref(count)))
    return count.value


def nvmlDeviceGetHandleByIndex(index: int) -> nvmlDevice_t:
    device = nvmlDevice_t()
    _check_return(
        _get_function("nvmlDeviceGetHandleByIndex_v2")(index, byref(device)),
    )
    return device


def nvmlDeviceGetName(device: nvmlDevice_t) -> str:
    name = create_string_buffer(_NVML_DEVICE_NAME_BUFFER_SIZE)
    _check_return(_get_function("nvmlDeviceGetName")(device, name, len(name)))
    return name.value.decode()


def nvmlDeviceGetUUID(device: nvmlDevice_t) -> str:
    uuid = create_string_buffer(_NVML_DEVICE_UUID_BUFFER_SIZE)
    _check_return(_get_function("nvmlDeviceGetUUID")(device, uuid, len(uuid)))
    return uuid.value.decode()


def nvmlDeviceGetPciInfo(device: nvmlDevice_t) -> c_nvmlPciInfo_t:
    pci = c_nvmlPciInfo_t()
    _check_return(_get_function("nvmlDeviceGetPciInfo_v3")(device, byref(pci)))
    return pci


def nvmlDeviceGetMinorNumber(device: nvmlDevice_t) -> int:
    minor = c_uint()
    _check_return(_get_function("nvmlDeviceGetMinorNumber")(device, byref(minor)))
    return minor.value


def nvmlDeviceGetBoardId(device: nvmlDevice_t) -> int:
    board_id = c_uint()
    _check_return(_get_function("nvmlDeviceGetBoardId")(device, byref(board_id)))
    return board_id.value


def nvmlDeviceGetMemoryInfo(device: nvmlDevice_t) -> c_nvmlMemory_t:
    memory = c_nvmlMemory_t()
    _check_return(_get_function("nvmlDeviceGetMemoryInfo")(device, byref(memory)))
    return memory


def nvmlDeviceGetUtilizationRates(device: nvmlDevice_t) -> c_nvmlUtilization_t:
    utilization = c_nvmlUtilization_t()
    _check_return(
        _get_function("nvmlDeviceGetUtilizationRates")(device, byref(utilization)),
    )
    return utilization


def nvmlDeviceGetTemperature(device: nvmlDevice_t, sensor: int) -> int:
    temperature = c_uint()
    _check_return(
        _get_function("nvmlDeviceGetTemperature")(
            device,
            sensor,
            byref(temperature),
        ),
    )
    return temperature.value


def nvmlDeviceGetPowerManagementDefaultLimit(device: nvmlDevice_t) -> int:
    limit = c_uint()
    _check_return(
        _get_function("nvmlDeviceGetPowerManagementDefaultLimit")(
            device,
            byref(limit),
        ),
    )
    return limit.value


def nvmlDeviceGetPowerUsage(device: nvmlDevice_t) -> int:
    power = c_uint()
    _check_return(_get_function("nvmlDeviceGetPowerUsage")(device, byref(power)))
    return power.value
