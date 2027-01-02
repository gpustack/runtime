from __future__ import annotations as __future_annotations__

import os
from ctypes import (
    CDLL,
    RTLD_LOCAL,
    Structure,
    byref,
    c_bool,
    c_char,
    c_float,
    c_int,
    c_uint32,
    c_uint64,
    create_string_buffer,
)
from pathlib import Path
from threading import Lock

from gpustack_runtime import envs

from ..__utils__ import clone_exception

MAX_CHAR_BUFF_LEN = 128
EFML_MAX_CHAR_BUFF_LEN = 128
MAX_DEVICE_COUNT = 128
MAX_PROCESS_COUNT = 64

EFML_SUCCESS = 0
EFML_ERROR_UNINITIALIZED = 1
EFML_ERROR_INVALID_ARGUMENT = 2
EFML_ERROR_NOT_SUPPORTED = 3
EFML_ERROR_LIBRARY_NOT_FOUND = 4
EFML_ERROR_INVALID_ERROR_CODE = 5
EFML_ERROR_DRIVER_NOT_LOADED = 6
EFML_ERROR_GCU_LARE_PORT_NUMBER_ERR = 7
EFML_ERROR_INVALID_INPUT = 8
EFML_ERROR_FUNCTION_NOT_FOUND = 9
EFML_ERROR_OPEN_DRIVER_VERSION = 10
EFML_ERROR_DRIVER_NOT_COMPATIBLE = 11
EFML_ERROR_NO_DEVICE = 12
EFML_ERROR_DEPRECATION = 13
EFML_ERROR_TIMEOUT = 253
EFML_ERROR_FAIL = 254
EFML_ERROR_MAX = 255

_ERROR_STRINGS = {
    EFML_SUCCESS: "Success",
    EFML_ERROR_UNINITIALIZED: "Uninitialized",
    EFML_ERROR_INVALID_ARGUMENT: "Invalid Argument",
    EFML_ERROR_NOT_SUPPORTED: "Not Supported",
    EFML_ERROR_LIBRARY_NOT_FOUND: "EFML Shared Library Not Found",
    EFML_ERROR_INVALID_ERROR_CODE: "Invalid Error Code",
    EFML_ERROR_DRIVER_NOT_LOADED: "Driver Not Loaded",
    EFML_ERROR_GCU_LARE_PORT_NUMBER_ERR: "GCU LARE Port Number Error",
    EFML_ERROR_INVALID_INPUT: "Invalid Input",
    EFML_ERROR_FUNCTION_NOT_FOUND: "Function Not Found",
    EFML_ERROR_OPEN_DRIVER_VERSION: "Open Driver Version Error",
    EFML_ERROR_DRIVER_NOT_COMPATIBLE: "Driver Not Compatible",
    EFML_ERROR_NO_DEVICE: "No Device",
    EFML_ERROR_DEPRECATION: "Deprecation",
    EFML_ERROR_TIMEOUT: "Timeout",
    EFML_ERROR_FAIL: "Fail",
    EFML_ERROR_MAX: "Max",
}


class EFMLError(Exception):
    def __init__(self, value: int):
        self.value = value
        super().__init__(value)

    def __str__(self) -> str:
        return _ERROR_STRINGS.get(self.value, f"Unknown EFML error {self.value}")


class c_efmlDeviceInfo_t(Structure):
    _fields_ = [
        ("name", c_char * MAX_CHAR_BUFF_LEN),
        ("vendor_id", c_uint32),
        ("device_id", c_uint32),
        ("domain_id", c_uint32),
        ("bus_id", c_uint32),
        ("dev_id", c_uint32),
        ("func_id", c_uint32),
        ("logic_id", c_uint32),
    ]


class c_efmlDevPowerInfo_t(Structure):
    _fields_ = [
        ("pwr_capability", c_float),
        ("cur_pwr_consumption", c_float),
    ]


class c_efmlDevMemInfo_t(Structure):
    _fields_ = [
        ("mem_total_size", c_uint64),
        ("mem_used", c_uint32),
    ]


class c_efmlDevThermalInfoV2_t(Structure):
    _fields_ = [
        ("cur_asic_temp", c_float),
        ("cur_mem_temp", c_float),
        ("cur_board_temp", c_float),
    ]


class c_efmlEccStatus_t(Structure):
    _fields_ = [
        ("enabled", c_bool),
        ("pending", c_bool),
        ("pdblack", c_bool),
        ("ecnt_sb", c_uint32),
        ("ecnt_db", c_uint32),
    ]


_LIB_NAMES = (
    "libefml.so.1",
    "libefml.so.2",
    "libefml.so",
)

_ABSOLUTE_LIB_PATHS = (
    "/usr/lib/x86_64-linux-gnu/libefml.so.1",
    "/usr/lib/aarch64-linux-gnu/libefml.so.1",
    "/usr/lib/libefml.so.1",
    "/usr/lib64/libefml.so.1",
    "/usr/lib/x86_64-linux-gnu/libefml.so",
    "/usr/lib/aarch64-linux-gnu/libefml.so",
    "/usr/lib/libefml.so",
    "/usr/lib64/libefml.so",
    "/usr/lib/libefml-arm.so",
    "/usr/local/efsmi/libefml.so",
)

_lib = None
_lib_load_exception: BaseException | None = None
_lib_load_lock = Lock()
_lib_initialized = False
_lib_init_exception: BaseException | None = None
_lib_init_lock = Lock()


def _resolve_library_paths() -> list[str]:
    paths: list[str] = []
    override = (os.getenv("EFML_LIB_PATH") or "").strip()
    if override:
        override_path = Path(override)
        if override_path.is_dir():
            paths.extend(str(override_path / name) for name in _LIB_NAMES)
        else:
            paths.append(override)
    paths.extend(_LIB_NAMES)
    paths.extend(_ABSOLUTE_LIB_PATHS)
    host_root = (envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT or "").rstrip("/")
    if host_root:
        paths.extend(f"{host_root}{path}" for path in _ABSOLUTE_LIB_PATHS)
    return paths


def _load_library():
    global _lib, _lib_load_exception
    if _lib is not None:
        return _lib
    with _lib_load_lock:
        if _lib is not None:
            return _lib
        if _lib_load_exception is not None:
            raise clone_exception(_lib_load_exception) from None
        for path in _resolve_library_paths():
            try:
                _lib = CDLL(path, mode=RTLD_LOCAL)
                break
            except OSError:
                continue
        if _lib is None:
            _lib_load_exception = EFMLError(EFML_ERROR_LIBRARY_NOT_FOUND)
            raise clone_exception(_lib_load_exception) from None
        return _lib


def _get_function(name: str):
    try:
        return getattr(_load_library(), name)
    except AttributeError:
        raise EFMLError(EFML_ERROR_FUNCTION_NOT_FOUND) from None


def _check_return(result: int) -> None:
    if result != EFML_SUCCESS:
        raise EFMLError(result)


def EfmlInit(no_driver: bool = False) -> None:
    global _lib_initialized, _lib_init_exception
    _load_library()
    with _lib_init_lock:
        if _lib_initialized:
            if _lib_init_exception is not None:
                raise clone_exception(_lib_init_exception) from None
            return
        try:
            _check_return(_get_function("EfmlInit")(c_bool(no_driver)))
        except Exception as e:
            _lib_init_exception = e
            _lib_initialized = True
            raise clone_exception(e) from None
        _lib_initialized = True


def EfmlShutdown() -> None:
    global _lib_initialized, _lib_init_exception
    with _lib_init_lock:
        if not _lib_initialized:
            return
        if _lib_init_exception is not None:
            _lib_initialized = False
            _lib_init_exception = None
            return
        _get_function("EfmlShutdown")()
        _lib_initialized = False


def EfmlErrorString(result: int) -> str:
    buf = create_string_buffer(MAX_CHAR_BUFF_LEN)
    _check_return(_get_function("EfmlErrorString")(c_int(result), buf))
    return buf.value.decode("utf-8", errors="replace")


def EfmlGetDriverVer() -> str:
    buf = create_string_buffer(MAX_CHAR_BUFF_LEN)
    _check_return(_get_function("EfmlGetDriverVer")(buf))
    return buf.value.decode("utf-8", errors="replace")


def EfmlGetDriverAccessPoint() -> str:
    buf = create_string_buffer(MAX_CHAR_BUFF_LEN)
    _check_return(_get_function("EfmlGetDriverAccessPoint")(buf))
    return buf.value.decode("utf-8", errors="replace")


def EfmlGetDevCount() -> int:
    count = c_uint32()
    _check_return(_get_function("EfmlGetDevCount")(byref(count)))
    return count.value


def EfmlGetDevInfo(dev_idx: int) -> c_efmlDeviceInfo_t:
    info = c_efmlDeviceInfo_t()
    _check_return(_get_function("EfmlGetDevInfo")(c_uint32(dev_idx), byref(info)))
    return info


def EfmlGetDevSKU(dev_idx: int) -> str:
    buf = create_string_buffer(MAX_CHAR_BUFF_LEN)
    _check_return(_get_function("EfmlGetDevSKU")(c_uint32(dev_idx), buf))
    return buf.value.decode("utf-8", errors="replace")


def EfmlGetDevUuid(dev_idx: int) -> str:
    buf = create_string_buffer(MAX_CHAR_BUFF_LEN)
    _check_return(_get_function("EfmlGetDevUuid")(c_uint32(dev_idx), buf))
    return buf.value.decode("utf-8", errors="replace")


def EfmlGetDevLogicId(dev_idx: int) -> int:
    logic_id = c_uint32()
    _check_return(
        _get_function("EfmlGetDevLogicId")(c_uint32(dev_idx), byref(logic_id)),
    )
    return logic_id.value


def EfmlGetDevMem(dev_idx: int) -> c_efmlDevMemInfo_t:
    mem = c_efmlDevMemInfo_t()
    _check_return(_get_function("EfmlGetDevMem")(c_uint32(dev_idx), byref(mem)))
    return mem


def EfmlGetDevDtuUsage(dev_idx: int) -> float:
    usage = c_float()
    _check_return(
        _get_function("EfmlGetDevDtuUsage")(c_uint32(dev_idx), byref(usage)),
    )
    return usage.value


def EfmlGetDevTempV2(dev_idx: int) -> c_efmlDevThermalInfoV2_t:
    temp = c_efmlDevThermalInfoV2_t()
    _check_return(
        _get_function("EfmlGetDevTempV2")(c_uint32(dev_idx), byref(temp)),
    )
    return temp


def EfmlGetDevPwr(dev_idx: int) -> c_efmlDevPowerInfo_t:
    pwr = c_efmlDevPowerInfo_t()
    _check_return(_get_function("EfmlGetDevPwr")(c_uint32(dev_idx), byref(pwr)))
    return pwr


def EfmlGetDevHealth(dev_idx: int) -> bool:
    health = c_bool()
    _check_return(
        _get_function("EfmlGetDevHealth")(c_uint32(dev_idx), byref(health)),
    )
    return bool(health.value)


def EfmlGetDevIsHealth(dev_idx: int) -> bool:
    is_health = c_bool()
    _check_return(
        _get_function("EfmlGetDevIsHealth")(c_uint32(dev_idx), byref(is_health)),
    )
    return bool(is_health.value)


def EfmlGetDevEccStatus(dev_idx: int) -> c_efmlEccStatus_t:
    status = c_efmlEccStatus_t()
    _check_return(
        _get_function("EfmlGetDevEccStatus")(c_uint32(dev_idx), byref(status)),
    )
    return status
