from __future__ import annotations as __future_annotations__

import ctypes
from ctypes import RTLD_LOCAL, c_char_p, c_int, sizeof
from threading import Barrier, Thread
from types import SimpleNamespace

import pytest

from gpustack_runtime import envs
from gpustack_runtime.detector import pyxpuml


@pytest.fixture(autouse=True)
def _reset_pyxpuml(monkeypatch):
    monkeypatch.setattr(pyxpuml, "_lib", None)
    monkeypatch.setattr(pyxpuml, "_lib_load_exception", None)
    monkeypatch.setattr(pyxpuml, "_lib_initialized", False)
    monkeypatch.setattr(pyxpuml, "_lib_init_exception", None)


class _FakeCDLL:
    def __init__(self, lib, accepted: set[str]):
        self.lib = lib
        self.accepted = accepted
        self.calls: list[tuple[str, int | None]] = []

    def __call__(self, path: str, mode: int | None = None):
        self.calls.append((path, mode))
        if path not in self.accepted:
            msg = f"cannot open {path}"
            raise OSError(msg)
        return self.lib


def test_struct_layouts_match_lp64_abi():
    expected = {
        pyxpuml.c_xpumlPciInfo_t: (
            128,
            [
                ("domain", 0, 4),
                ("bus", 4, 4),
                ("device", 8, 4),
                ("function", 12, 4),
                ("pciDeviceId", 16, 4),
                ("pciSubSystemId", 20, 4),
                ("busId", 24, 32),
                ("reserved", 56, 72),
            ],
        ),
        pyxpuml.c_xpumlUtilization_t: (
            128,
            [
                ("xpu", 0, 4),
                ("memory", 4, 4),
                ("decode", 8, 4),
                ("encode", 12, 4),
                ("image", 16, 4),
                ("reserved", 20, 108),
            ],
        ),
        pyxpuml.c_xpumlMemory_t: (
            128,
            [
                ("pageSizeGlobalMemory", 0, 8),
                ("totalGlobalMemory", 8, 8),
                ("freeGlobalMemory", 16, 8),
                ("usedGlobalMemory", 24, 8),
                ("pageSizeL3Memory", 32, 8),
                ("totalL3Memory", 40, 8),
                ("freeL3Memory", 48, 8),
                ("usedL3Memory", 56, 8),
                ("reserved", 64, 64),
            ],
        ),
        pyxpuml.c_xpumlProcessInfo_t: (
            128,
            [
                ("pid", 0, 4),
                ("usedGlobalMemory", 8, 8),
                ("usedL3Memory", 16, 8),
                ("root_ns_pid", 24, 4),
                ("reserved_u32", 28, 4),
                ("reserved", 32, 96),
            ],
        ),
    }

    for struct_cls, (expected_size, fields) in expected.items():
        assert sizeof(struct_cls) == expected_size
        for name, expected_offset, expected_field_size in fields:
            field_desc = getattr(struct_cls, name)
            assert field_desc.offset == expected_offset
            assert field_desc.size == expected_field_size


def test_constants_match_xpuml_header():
    assert pyxpuml.XPUML_VALUE_NOT_AVAILABLE == -1
    assert pyxpuml.XPUML_DEVICE_PCI_BUS_ID_BUFFER_SIZE == 32
    assert pyxpuml.XPUML_DEVICE_UUID_BUFFER_SIZE == 96
    assert pyxpuml.XPUML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE == 80
    assert pyxpuml.XPUML_DEVICE_NAME_BUFFER_SIZE == 96
    assert pyxpuml.XPUML_DEVICE_MAX_PROCESS_COUNT == 100

    assert pyxpuml.XPUML_SUCCESS == 0
    assert pyxpuml.XPUML_ERROR_UNINITIALIZED == 1
    assert pyxpuml.XPUML_ERROR_INVALID_ARGUMENT == 2
    assert pyxpuml.XPUML_ERROR_NOT_SUPPORTED == 3
    assert pyxpuml.XPUML_ERROR_NO_PERMISSION == 4
    assert pyxpuml.XPUML_ERROR_ALREADY_INITIALIZED == 5
    assert pyxpuml.XPUML_ERROR_NOT_FOUND == 6
    assert pyxpuml.XPUML_ERROR_INSUFFICIENT_SIZE == 7
    assert pyxpuml.XPUML_ERROR_DRIVER_NOT_LOADED == 9
    assert pyxpuml.XPUML_ERROR_LIBRARY_NOT_FOUND == 12
    assert pyxpuml.XPUML_ERROR_FUNCTION_NOT_FOUND == 13
    assert pyxpuml.XPUML_ERROR_FREQ_NOT_SUPPORTED == 24
    assert pyxpuml.XPUML_ERROR_UNKNOWN == 999

    assert pyxpuml.XPUML_TEMPERATURE_XPU == 0
    assert pyxpuml.XPUML_MEMORY_ERROR_TYPE_CORRECTED == 0
    assert pyxpuml.XPUML_MEMORY_ERROR_TYPE_UNCORRECTED == 1
    assert pyxpuml.XPUML_VOLATILE_ECC == 0
    assert pyxpuml.XPUML_AGGREGATE_ECC == 1
    assert pyxpuml.XPUML_DEVICE_STATE_UNUSED == 0
    assert pyxpuml.XPUML_DEVICE_STATE_RUNNING == 201
    assert pyxpuml.XPUML_DEVICE_STATE_IN_RESET == 205
    assert pyxpuml.XPUML_DEVICE_STATE_ERROR == 207
    assert pyxpuml.XPUML_DEVICE_STATE_IN_EXCEPTION == 208


def test_resolve_library_paths_default_with_host_root(monkeypatch):
    monkeypatch.delenv("XPUML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host/")

    assert pyxpuml._resolve_library_paths() == [
        "/usr/local/xpu/so/libxpuml.so.1",
        "/usr/local/xpu/lib64/libxpuml.so.1",
        "libxpuml.so.1",
        "libxpuml.so",
        "/host/usr/local/xpu/so/libxpuml.so.1",
        "/host/usr/lib/libxpuml.so.1",
        "/host/usr/lib64/libxpuml.so.1",
    ]


def test_resolve_library_paths_omits_host_root_when_empty(monkeypatch):
    monkeypatch.delenv("XPUML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")

    assert pyxpuml._resolve_library_paths() == [
        "/usr/local/xpu/so/libxpuml.so.1",
        "/usr/local/xpu/lib64/libxpuml.so.1",
        "libxpuml.so.1",
        "libxpuml.so",
    ]


def test_resolve_library_paths_override_file_and_dir(monkeypatch, tmp_path):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")

    monkeypatch.setenv("XPUML_LIB_PATH", "  /opt/custom/libxpuml.so.9  ")
    assert pyxpuml._resolve_library_paths() == [
        "/opt/custom/libxpuml.so.9",
        "/usr/local/xpu/so/libxpuml.so.1",
        "/usr/local/xpu/lib64/libxpuml.so.1",
        "libxpuml.so.1",
        "libxpuml.so",
    ]

    monkeypatch.setenv("XPUML_LIB_PATH", f" {tmp_path} ")
    assert pyxpuml._resolve_library_paths() == [
        str(tmp_path / "libxpuml.so.1"),
        str(tmp_path / "libxpuml.so"),
        "/usr/local/xpu/so/libxpuml.so.1",
        "/usr/local/xpu/lib64/libxpuml.so.1",
        "libxpuml.so.1",
        "libxpuml.so",
    ]


def test_load_uses_rtld_local_and_search_order(monkeypatch):
    monkeypatch.delenv("XPUML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host")

    init_calls = []
    lib = SimpleNamespace(
        xpumlInit=lambda: init_calls.append(True) or pyxpuml.XPUML_SUCCESS,
    )
    fake_cdll = _FakeCDLL(lib, {"/host/usr/lib64/libxpuml.so.1"})
    monkeypatch.setattr(pyxpuml, "CDLL", fake_cdll)

    pyxpuml.xpumlInit()
    pyxpuml.xpumlInit()

    assert fake_cdll.calls == [
        ("/usr/local/xpu/so/libxpuml.so.1", RTLD_LOCAL),
        ("/usr/local/xpu/lib64/libxpuml.so.1", RTLD_LOCAL),
        ("libxpuml.so.1", RTLD_LOCAL),
        ("libxpuml.so", RTLD_LOCAL),
        ("/host/usr/local/xpu/so/libxpuml.so.1", RTLD_LOCAL),
        ("/host/usr/lib/libxpuml.so.1", RTLD_LOCAL),
        ("/host/usr/lib64/libxpuml.so.1", RTLD_LOCAL),
    ]
    assert init_calls == [True]


def test_init_accepts_already_initialized_and_shutdown_resets(monkeypatch):
    calls = []

    def init():
        calls.append("init")
        return pyxpuml.XPUML_ERROR_ALREADY_INITIALIZED

    def shutdown():
        calls.append("shutdown")
        return pyxpuml.XPUML_SUCCESS

    lib = SimpleNamespace(xpumlInit=init, xpumlShutdown=shutdown)
    monkeypatch.setattr(pyxpuml, "_lib", lib)

    pyxpuml.xpumlShutdown()
    assert calls == []

    pyxpuml.xpumlInit()
    assert pyxpuml._lib_initialized is True

    pyxpuml.xpumlShutdown()
    assert pyxpuml._lib_initialized is False

    pyxpuml.xpumlInit()
    assert calls == ["init", "shutdown", "init"]


def test_cached_load_failure_fails_fast_with_fresh_exceptions(monkeypatch):
    monkeypatch.delenv("XPUML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    fake_cdll = _FakeCDLL(object(), set())
    monkeypatch.setattr(pyxpuml, "CDLL", fake_cdll)

    with pytest.raises(pyxpuml.XPUMLError) as exc1:
        pyxpuml.xpumlInit()

    first_call_count = len(fake_cdll.calls)
    assert first_call_count == 4
    assert exc1.value.value == pyxpuml.XPUML_ERROR_LIBRARY_NOT_FOUND

    with pytest.raises(pyxpuml.XPUMLError) as exc2:
        pyxpuml.xpumlInit()

    with pytest.raises(pyxpuml.XPUMLError) as exc3:
        pyxpuml.xpumlDeviceGetCount()

    assert len(fake_cdll.calls) == first_call_count
    assert exc2.value.value == pyxpuml.XPUML_ERROR_LIBRARY_NOT_FOUND
    assert exc3.value.value == pyxpuml.XPUML_ERROR_LIBRARY_NOT_FOUND
    assert exc1.value is not exc2.value
    assert exc2.value is not exc3.value


def test_cached_init_failure_fails_fast_with_fresh_exceptions(monkeypatch):
    init_calls = []

    def fail_init():
        init_calls.append(True)
        return pyxpuml.XPUML_ERROR_DRIVER_NOT_LOADED

    lib = SimpleNamespace(xpumlInit=fail_init)
    fake_cdll = _FakeCDLL(lib, {"libxpuml.so.1"})
    monkeypatch.setattr(pyxpuml, "CDLL", fake_cdll)

    with pytest.raises(pyxpuml.XPUMLError) as exc1:
        pyxpuml.xpumlInit()

    cdll_calls_after_first = len(fake_cdll.calls)
    assert init_calls == [True]
    assert exc1.value.value == pyxpuml.XPUML_ERROR_DRIVER_NOT_LOADED

    with pytest.raises(pyxpuml.XPUMLError) as exc2:
        pyxpuml.xpumlInit()

    assert len(fake_cdll.calls) == cdll_calls_after_first
    assert init_calls == [True]
    assert exc2.value.value == pyxpuml.XPUML_ERROR_DRIVER_NOT_LOADED
    assert exc1.value is not exc2.value


def test_error_string_and_xpuml_error_str(monkeypatch):
    err = pyxpuml.XPUMLError(pyxpuml.XPUML_ERROR_NO_PERMISSION)
    assert "Permission" in str(err)
    assert "4242" in str(pyxpuml.XPUMLError(4242))

    class StubFn:
        def __init__(self):
            self.argtypes = None
            self.restype = None

        def __call__(self, result):
            assert result == pyxpuml.XPUML_ERROR_NO_PERMISSION
            return b"Vendor No Permission"

    stub = StubFn()
    monkeypatch.setattr(pyxpuml, "_lib", SimpleNamespace(xpumlErrorString=stub))

    assert (
        pyxpuml.xpumlErrorString(pyxpuml.XPUML_ERROR_NO_PERMISSION)
        == "Vendor No Permission"
    )
    assert stub.argtypes == [c_int]
    assert stub.restype is c_char_p
    assert str(err) == "Vendor No Permission"

    monkeypatch.setattr(
        pyxpuml,
        "_lib",
        SimpleNamespace(xpumlErrorString=lambda _result: None),
    )
    assert (
        pyxpuml.xpumlErrorString(pyxpuml.XPUML_ERROR_NO_PERMISSION)
        == "Insufficient Permissions"
    )
    assert str(err) == "Insufficient Permissions"


def test_concurrent_init_loads_and_initializes_once(monkeypatch):
    monkeypatch.delenv("XPUML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    init_calls = []

    def init():
        init_calls.append(True)
        return pyxpuml.XPUML_SUCCESS

    fake_cdll = _FakeCDLL(SimpleNamespace(xpumlInit=init), {"libxpuml.so.1"})
    monkeypatch.setattr(pyxpuml, "CDLL", fake_cdll)

    barrier = Barrier(4)

    def worker():
        barrier.wait()
        pyxpuml.xpumlInit()

    threads = [Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert init_calls == [True]
    assert sum(1 for path, _ in fake_cdll.calls if path == "libxpuml.so.1") == 1


def test_wrappers_normal_paths(monkeypatch):
    device_handle = pyxpuml.xpumlDevice_t()

    def get_driver_version(buf, length):
        assert length == pyxpuml.XPUML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE
        buf.value = b"5.0.21.47"
        return pyxpuml.XPUML_SUCCESS

    def get_count(count_ref):
        count_ref._obj.value = 4
        return pyxpuml.XPUML_SUCCESS

    def get_handle(index, dev_ref):
        assert index == 2
        ctypes.cast(dev_ref, ctypes.POINTER(ctypes.c_void_p)).contents.value = 0x1234
        return pyxpuml.XPUML_SUCCESS

    def get_name(dev, buf, length):
        assert dev is device_handle
        assert length == pyxpuml.XPUML_DEVICE_NAME_BUFFER_SIZE
        buf.value = b"Kunlunxin P800"
        return pyxpuml.XPUML_SUCCESS

    def get_uuid(dev, buf, length):
        assert dev is device_handle
        assert length == pyxpuml.XPUML_DEVICE_UUID_BUFFER_SIZE
        buf.value = b"XPU-0000-1111"
        return pyxpuml.XPUML_SUCCESS

    def get_minor(dev, minor_ref):
        assert dev is device_handle
        minor_ref._obj.value = 3
        return pyxpuml.XPUML_SUCCESS

    def get_pci(dev, pci_ref):
        assert dev is device_handle
        pci_ref._obj.domain = 0
        pci_ref._obj.bus = 0x25
        pci_ref._obj.device = 0
        pci_ref._obj.function = 0
        pci_ref._obj.pciDeviceId = 0x36081D22
        pci_ref._obj.busId = b"0000:25:00.0"
        return pyxpuml.XPUML_SUCCESS

    def get_mem(dev, mem_ref):
        assert dev is device_handle
        mem_ref._obj.totalGlobalMemory = 96 * 1024**3
        mem_ref._obj.freeGlobalMemory = 64 * 1024**3
        mem_ref._obj.usedGlobalMemory = 32 * 1024**3
        return pyxpuml.XPUML_SUCCESS

    def get_util(dev, util_ref):
        assert dev is device_handle
        util_ref._obj.xpu = 75
        util_ref._obj.memory = 50
        return pyxpuml.XPUML_SUCCESS

    def get_temp(dev, sensor, temp_ref):
        assert dev is device_handle
        assert sensor == pyxpuml.XPUML_TEMPERATURE_XPU
        temp_ref._obj.value = 62
        return pyxpuml.XPUML_SUCCESS

    def get_power(dev, power_ref):
        assert dev is device_handle
        power_ref._obj.value = 210000
        return pyxpuml.XPUML_SUCCESS

    def get_state(dev, state_ref):
        assert dev is device_handle
        state_ref._obj.value = pyxpuml.XPUML_DEVICE_STATE_RUNNING
        return pyxpuml.XPUML_SUCCESS

    def get_ecc(dev, err_type, cnt_type, ecc_ref):
        assert dev is device_handle
        assert err_type == pyxpuml.XPUML_MEMORY_ERROR_TYPE_UNCORRECTED
        assert cnt_type == pyxpuml.XPUML_AGGREGATE_ECC
        ecc_ref._obj.value = 7
        return pyxpuml.XPUML_SUCCESS

    def get_procs(dev, count_ref, infos):
        assert dev is device_handle
        assert count_ref._obj.value == pyxpuml.XPUML_DEVICE_MAX_PROCESS_COUNT
        count_ref._obj.value = 2
        infos[0].pid = 101
        infos[0].usedGlobalMemory = 1024
        infos[0].root_ns_pid = 201
        infos[1].pid = 102
        infos[1].usedGlobalMemory = 2048
        infos[1].root_ns_pid = 202
        return pyxpuml.XPUML_SUCCESS

    lib = SimpleNamespace(
        xpumlSystemGetDriverVersion=get_driver_version,
        xpumlDeviceGetCount=get_count,
        xpumlDeviceGetHandleByIndex=get_handle,
        xpumlDeviceGetName=get_name,
        xpumlDeviceGetUUID=get_uuid,
        xpumlDeviceGetMinorNumber=get_minor,
        xpumlDeviceGetPciInfo=get_pci,
        xpumlDeviceGetMemoryInfo=get_mem,
        xpumlDeviceGetUtilizationRates=get_util,
        xpumlDeviceGetTemperature=get_temp,
        xpumlDeviceGetPowerUsage=get_power,
        xpumlDeviceGetState=get_state,
        xpumlDeviceGetTotalEccErrors=get_ecc,
        xpumlDeviceGetComputeRunningProcesses=get_procs,
    )
    monkeypatch.setattr(pyxpuml, "_lib", lib)

    assert pyxpuml.xpumlSystemGetDriverVersion() == "5.0.21.47"
    assert pyxpuml.xpumlDeviceGetCount() == 4
    assert (
        ctypes.cast(pyxpuml.xpumlDeviceGetHandleByIndex(2), ctypes.c_void_p).value
        == 0x1234
    )
    assert pyxpuml.xpumlDeviceGetName(device_handle) == "Kunlunxin P800"
    assert pyxpuml.xpumlDeviceGetUUID(device_handle) == "XPU-0000-1111"
    assert pyxpuml.xpumlDeviceGetMinorNumber(device_handle) == 3

    pci = pyxpuml.xpumlDeviceGetPciInfo(device_handle)
    assert pci.bus == 0x25
    assert pci.busId == b"0000:25:00.0"

    mem = pyxpuml.xpumlDeviceGetMemoryInfo(device_handle)
    assert mem.totalGlobalMemory == 96 * 1024**3
    assert mem.usedGlobalMemory == 32 * 1024**3

    util = pyxpuml.xpumlDeviceGetUtilizationRates(device_handle)
    assert util.xpu == 75
    assert util.memory == 50

    assert pyxpuml.xpumlDeviceGetTemperature(device_handle) == 62
    assert pyxpuml.xpumlDeviceGetPowerUsage(device_handle) == 210000
    assert (
        pyxpuml.xpumlDeviceGetState(device_handle) == pyxpuml.XPUML_DEVICE_STATE_RUNNING
    )
    assert (
        pyxpuml.xpumlDeviceGetTotalEccErrors(
            device_handle,
            pyxpuml.XPUML_MEMORY_ERROR_TYPE_UNCORRECTED,
            pyxpuml.XPUML_AGGREGATE_ECC,
        )
        == 7
    )

    procs = pyxpuml.xpumlDeviceGetComputeRunningProcesses(device_handle)
    assert [(p.pid, p.usedGlobalMemory, p.root_ns_pid) for p in procs] == [
        (101, 1024, 201),
        (102, 2048, 202),
    ]


def test_running_processes_raises_when_insufficient_size_retries_exhausted(monkeypatch):
    device_handle = pyxpuml.xpumlDevice_t()
    calls = []

    def get_procs(_dev, count_ref, _infos):
        calls.append(count_ref._obj.value)
        return pyxpuml.XPUML_ERROR_INSUFFICIENT_SIZE

    monkeypatch.setattr(
        pyxpuml,
        "_lib",
        SimpleNamespace(xpumlDeviceGetComputeRunningProcesses=get_procs),
    )

    with pytest.raises(pyxpuml.XPUMLError) as exc_info:
        pyxpuml.xpumlDeviceGetComputeRunningProcesses(device_handle)

    assert exc_info.value.value == pyxpuml.XPUML_ERROR_INSUFFICIENT_SIZE
    assert len(calls) == pyxpuml._MAX_PROCESS_RETRIES


def test_running_processes_retries_on_insufficient_size(monkeypatch):
    device_handle = pyxpuml.xpumlDevice_t()
    seen_capacities = []

    def get_procs(_dev, count_ref, infos):
        seen_capacities.append(count_ref._obj.value)
        if len(seen_capacities) == 1:
            count_ref._obj.value = 150
            return pyxpuml.XPUML_ERROR_INSUFFICIENT_SIZE
        assert len(infos) >= 150
        count_ref._obj.value = 1
        infos[0].pid = 999
        infos[0].usedGlobalMemory = 4096
        return pyxpuml.XPUML_SUCCESS

    monkeypatch.setattr(
        pyxpuml,
        "_lib",
        SimpleNamespace(xpumlDeviceGetComputeRunningProcesses=get_procs),
    )

    procs = pyxpuml.xpumlDeviceGetComputeRunningProcesses(device_handle)
    assert seen_capacities == [pyxpuml.XPUML_DEVICE_MAX_PROCESS_COUNT, 150]
    assert [(p.pid, p.usedGlobalMemory) for p in procs] == [(999, 4096)]


def test_running_processes_doubles_capacity_if_driver_leaves_count_unchanged(
    monkeypatch,
):
    device_handle = pyxpuml.xpumlDevice_t()
    seen_capacities = []

    def get_procs(_dev, count_ref, infos):
        seen_capacities.append(count_ref._obj.value)
        if len(seen_capacities) == 1:
            return pyxpuml.XPUML_ERROR_INSUFFICIENT_SIZE
        assert len(infos) == pyxpuml.XPUML_DEVICE_MAX_PROCESS_COUNT * 2
        count_ref._obj.value = 0
        return pyxpuml.XPUML_SUCCESS

    monkeypatch.setattr(
        pyxpuml,
        "_lib",
        SimpleNamespace(xpumlDeviceGetComputeRunningProcesses=get_procs),
    )

    assert pyxpuml.xpumlDeviceGetComputeRunningProcesses(device_handle) == []
    assert seen_capacities == [
        pyxpuml.XPUML_DEVICE_MAX_PROCESS_COUNT,
        pyxpuml.XPUML_DEVICE_MAX_PROCESS_COUNT * 2,
    ]


@pytest.mark.parametrize(
    "call",
    [
        lambda: pyxpuml.xpumlInit(),
        lambda: pyxpuml.xpumlErrorString(pyxpuml.XPUML_SUCCESS),
        lambda: pyxpuml.xpumlSystemGetDriverVersion(),
        lambda: pyxpuml.xpumlDeviceGetCount(),
        lambda: pyxpuml.xpumlDeviceGetHandleByIndex(0),
        lambda: pyxpuml.xpumlDeviceGetName(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetUUID(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetMinorNumber(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetPciInfo(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetMemoryInfo(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetUtilizationRates(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetTemperature(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetPowerUsage(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetState(pyxpuml.xpumlDevice_t()),
        lambda: pyxpuml.xpumlDeviceGetTotalEccErrors(
            pyxpuml.xpumlDevice_t(),
            pyxpuml.XPUML_MEMORY_ERROR_TYPE_CORRECTED,
            pyxpuml.XPUML_VOLATILE_ECC,
        ),
        lambda: pyxpuml.xpumlDeviceGetComputeRunningProcesses(pyxpuml.xpumlDevice_t()),
    ],
)
def test_missing_function_raises_function_not_found(monkeypatch, call):
    monkeypatch.setattr(pyxpuml, "_lib", SimpleNamespace())

    with pytest.raises(pyxpuml.XPUMLError) as exc_info:
        call()

    assert exc_info.value.value == pyxpuml.XPUML_ERROR_FUNCTION_NOT_FOUND


def test_shutdown_missing_function_raises_when_initialized(monkeypatch):
    monkeypatch.setattr(pyxpuml, "_lib", SimpleNamespace())
    monkeypatch.setattr(pyxpuml, "_lib_initialized", True)

    with pytest.raises(pyxpuml.XPUMLError) as exc_info:
        pyxpuml.xpumlShutdown()

    assert exc_info.value.value == pyxpuml.XPUML_ERROR_FUNCTION_NOT_FOUND


@pytest.mark.parametrize(
    "symbol,call",
    [
        ("xpumlInit", lambda: pyxpuml.xpumlInit()),
        ("xpumlSystemGetDriverVersion", lambda: pyxpuml.xpumlSystemGetDriverVersion()),
        ("xpumlDeviceGetCount", lambda: pyxpuml.xpumlDeviceGetCount()),
        ("xpumlDeviceGetHandleByIndex", lambda: pyxpuml.xpumlDeviceGetHandleByIndex(0)),
        (
            "xpumlDeviceGetName",
            lambda: pyxpuml.xpumlDeviceGetName(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetUUID",
            lambda: pyxpuml.xpumlDeviceGetUUID(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetMinorNumber",
            lambda: pyxpuml.xpumlDeviceGetMinorNumber(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetPciInfo",
            lambda: pyxpuml.xpumlDeviceGetPciInfo(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetMemoryInfo",
            lambda: pyxpuml.xpumlDeviceGetMemoryInfo(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetUtilizationRates",
            lambda: pyxpuml.xpumlDeviceGetUtilizationRates(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetTemperature",
            lambda: pyxpuml.xpumlDeviceGetTemperature(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetPowerUsage",
            lambda: pyxpuml.xpumlDeviceGetPowerUsage(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetState",
            lambda: pyxpuml.xpumlDeviceGetState(pyxpuml.xpumlDevice_t()),
        ),
        (
            "xpumlDeviceGetTotalEccErrors",
            lambda: pyxpuml.xpumlDeviceGetTotalEccErrors(
                pyxpuml.xpumlDevice_t(),
                pyxpuml.XPUML_MEMORY_ERROR_TYPE_CORRECTED,
                pyxpuml.XPUML_VOLATILE_ECC,
            ),
        ),
        (
            "xpumlDeviceGetComputeRunningProcesses",
            lambda: pyxpuml.xpumlDeviceGetComputeRunningProcesses(
                pyxpuml.xpumlDevice_t(),
            ),
        ),
    ],
)
def test_nonzero_return_raises_xpuml_error(monkeypatch, symbol, call):
    monkeypatch.setattr(
        pyxpuml,
        "_lib",
        SimpleNamespace(**{symbol: lambda *_args: pyxpuml.XPUML_ERROR_NOT_SUPPORTED}),
    )

    with pytest.raises(pyxpuml.XPUMLError, match="Not Supported") as exc_info:
        call()

    assert exc_info.value.value == pyxpuml.XPUML_ERROR_NOT_SUPPORTED


def test_shutdown_nonzero_return_raises_xpuml_error(monkeypatch):
    monkeypatch.setattr(
        pyxpuml,
        "_lib",
        SimpleNamespace(xpumlShutdown=lambda: pyxpuml.XPUML_ERROR_UNINITIALIZED),
    )
    monkeypatch.setattr(pyxpuml, "_lib_initialized", True)

    with pytest.raises(pyxpuml.XPUMLError) as exc_info:
        pyxpuml.xpumlShutdown()

    assert exc_info.value.value == pyxpuml.XPUML_ERROR_UNINITIALIZED
