from __future__ import annotations as __future_annotations__

import ctypes
from types import SimpleNamespace

import pytest

from gpustack_runtime import envs
from gpustack_runtime.detector import pybrml


@pytest.fixture(autouse=True)
def _reset_pybrml(monkeypatch):
    monkeypatch.setattr(pybrml, "_lib", None)
    monkeypatch.setattr(pybrml, "_lib_load_exception", None)
    monkeypatch.setattr(pybrml, "_lib_initialized", False)
    monkeypatch.setattr(pybrml, "_lib_init_exception", None)
    monkeypatch.delenv("BRML_LIB_PATH", raising=False)


class _FakeCDLL:
    def __init__(self, lib=None, accepted: set[str] | None = None):
        self.lib = lib
        self.accepted = accepted
        self.calls: list[tuple[str, int | None]] = []

    def __call__(self, path: str, mode: int | None = None):
        self.calls.append((path, mode))
        if self.accepted is None and self.lib is not None:
            return self.lib
        if self.accepted is not None and path in self.accepted:
            return self.lib
        msg = f"cannot open {path}"
        raise OSError(msg)


def _assert_field_layouts(
    struct_cls,
    expected_size: int,
    fields: list[tuple[str, int, int]],
) -> None:
    assert ctypes.sizeof(struct_cls) == expected_size
    for name, offset, size in fields:
        descriptor = getattr(struct_cls, name)
        assert descriptor.offset == offset
        assert descriptor.size == size


def test_struct_layouts_match_brml_h():
    _assert_field_layouts(
        pybrml.c_brmlPciInfo_t,
        56,
        [
            ("domain", 0, 4),
            ("bus", 4, 4),
            ("device", 8, 4),
            ("function", 12, 4),
            ("pciDeviceId", 16, 4),
            ("pciSubSystemId", 20, 4),
            ("busId", 24, 32),
        ],
    )
    _assert_field_layouts(
        pybrml.c_brmlUtilization_t,
        8,
        [
            ("gpu", 0, 4),
            ("memory", 4, 4),
        ],
    )
    _assert_field_layouts(
        pybrml.c_brmlMemory_t,
        24,
        [
            ("total", 0, 8),
            ("free", 8, 8),
            ("used", 16, 8),
        ],
    )
    _assert_field_layouts(
        pybrml.c_brmlGPUInfo_t,
        384,
        [
            ("name", 0, 96),
            ("id", 96, 96),
            ("serial", 192, 96),
            ("board_id", 288, 96),
        ],
    )


def test_constants_match_brml_h():
    assert pybrml.BRML_VALUE_NOT_AVAILABLE == -1
    assert pybrml.BRML_DEVICE_PCI_BUS_ID_BUFFER_SIZE == 32
    assert pybrml.BRML_DEVICE_UUID_BUFFER_SIZE == 80
    assert pybrml.BRML_DEVICE_SERIAL_BUFFER_SIZE == 32
    assert pybrml.BRML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE == 80
    assert pybrml.BRML_DEVICE_NAME_BUFFER_SIZE == 64

    assert pybrml.BRML_SUCCESS == 0
    assert pybrml.BRML_ERROR_UNINITIALIZED == 1
    assert pybrml.BRML_ERROR_INVALID_ARGUMENT == 2
    assert pybrml.BRML_ERROR_NOT_SUPPORTED == 3
    assert pybrml.BRML_ERROR_NO_PERMISSION == 4
    assert pybrml.BRML_ERROR_NOT_FOUND == 5
    assert pybrml.BRML_ERROR_INSUFFICIENT_SIZE == 6
    assert pybrml.BRML_ERROR_DRIVER_NOT_LOADED == 7
    assert pybrml.BRML_ERROR_TIMEOUT == 8
    assert pybrml.BRML_ERROR_UNEXPECTED_DATA == 9
    assert pybrml.BRML_ERROR_UNEXPECTED_SIZE == 10
    assert pybrml.BRML_ERROR_NO_DATA == 11
    assert pybrml.BRML_ERROR_INSUFFICIENT_RESOURCES == 12
    assert pybrml.BRML_ERROR_FILE_ERROR == 13
    assert pybrml.BRML_ERROR_INTERRUPT == 14
    assert pybrml.BRML_ERROR_BUSY == 15
    assert pybrml.BRML_ERROR_DRIVER_VERSION_MISMATCH == 16
    assert pybrml.BRML_ERROR_IN_USE == 17
    assert pybrml.BRML_ERROR_UNKNOWN == 0xFF
    assert pybrml.BRML_ERROR_FUNCTION_NOT_FOUND == -999
    assert pybrml.BRML_ERROR_LIBRARY_NOT_FOUND == -1000

    assert pybrml.BRML_TEMPERATURE_GPU == 0
    assert pybrml.BRML_TEMPERATURE_MEMORY == 1
    assert pybrml.BRML_TEMPERATURE_SPC == 2

    assert pybrml.BRML_HEALTH_STATUS_OK == 0
    assert pybrml.BRML_HEALTH_STATUS_WARNING == 1
    assert pybrml.BRML_HEALTH_STATUS_CRITICAL_WARNING == 2
    assert pybrml.BRML_HEALTH_STATUS_ERROR == 3


def test_library_search_default_paths_with_host_root(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host/")
    fake = _FakeCDLL(SimpleNamespace(brmlInit=lambda: pybrml.BRML_SUCCESS), set())
    monkeypatch.setattr(pybrml, "CDLL", fake)

    with pytest.raises(pybrml.BRMLError) as exc_info:
        pybrml.brmlInit()

    assert exc_info.value.value == pybrml.BRML_ERROR_LIBRARY_NOT_FOUND
    assert [path for path, _ in fake.calls] == [
        "/usr/local/birensupa/driver/biren-smi/lib/libbiren-ml.so.1",
        "libbiren-ml.so.1",
        "libbiren-ml.so",
        "/host/usr/local/birensupa/driver/biren-smi/lib/libbiren-ml.so.1",
        "/host/usr/lib/libbiren-ml.so.1",
        "/host/usr/lib64/libbiren-ml.so.1",
    ]
    assert all(mode == ctypes.RTLD_LOCAL for _, mode in fake.calls)


def test_library_search_omits_host_root_when_empty(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    fake = _FakeCDLL(SimpleNamespace(), set())
    monkeypatch.setattr(pybrml, "CDLL", fake)

    with pytest.raises(pybrml.BRMLError) as exc_info:
        pybrml._load_library()

    assert exc_info.value.value == pybrml.BRML_ERROR_LIBRARY_NOT_FOUND
    assert [path for path, _ in fake.calls] == [
        "/usr/local/birensupa/driver/biren-smi/lib/libbiren-ml.so.1",
        "libbiren-ml.so.1",
        "libbiren-ml.so",
    ]
    assert all(mode == ctypes.RTLD_LOCAL for _, mode in fake.calls)


def test_library_search_brml_lib_path_file_and_directory(monkeypatch, tmp_path):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")

    # File override (non-directory) is probed directly first.
    monkeypatch.setenv("BRML_LIB_PATH", "  /opt/custom/libbiren-ml.so.9  ")
    fake_file = _FakeCDLL(SimpleNamespace(), {"/opt/custom/libbiren-ml.so.9"})
    monkeypatch.setattr(pybrml, "CDLL", fake_file)
    pybrml._load_library()
    assert fake_file.calls == [("/opt/custom/libbiren-ml.so.9", ctypes.RTLD_LOCAL)]

    # Reset and test existing directory override.
    monkeypatch.setattr(pybrml, "_lib", None)
    monkeypatch.setattr(pybrml, "_lib_load_exception", None)
    monkeypatch.setenv("BRML_LIB_PATH", str(tmp_path))
    fake_dir = _FakeCDLL(
        SimpleNamespace(),
        {str(tmp_path / "libbiren-ml.so")},
    )
    monkeypatch.setattr(pybrml, "CDLL", fake_dir)
    pybrml._load_library()
    assert fake_dir.calls == [
        (str(tmp_path / "libbiren-ml.so.1"), ctypes.RTLD_LOCAL),
        (str(tmp_path / "libbiren-ml.so"), ctypes.RTLD_LOCAL),
    ]


def test_cached_load_failure_clones_exception_and_skips_reload(monkeypatch):
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    fake = _FakeCDLL(SimpleNamespace(), set())
    monkeypatch.setattr(pybrml, "CDLL", fake)

    with pytest.raises(pybrml.BRMLError) as exc1:
        pybrml.brmlDeviceGetCount()
    calls_after_first = len(fake.calls)

    with pytest.raises(pybrml.BRMLError) as exc2:
        pybrml.brmlDeviceGetCount()

    assert exc1.value.value == pybrml.BRML_ERROR_LIBRARY_NOT_FOUND
    assert exc2.value.value == pybrml.BRML_ERROR_LIBRARY_NOT_FOUND
    assert exc1.value is not exc2.value
    assert len(fake.calls) == calls_after_first


def test_cached_init_failure_clones_exception_and_skips_reinit(monkeypatch):
    init_calls = []

    def fail_init():
        init_calls.append(True)
        return pybrml.BRML_ERROR_DRIVER_NOT_LOADED

    fake = _FakeCDLL(SimpleNamespace(brmlInit=fail_init))
    monkeypatch.setattr(pybrml, "CDLL", fake)

    with pytest.raises(pybrml.BRMLError, match="DRIVER_NOT_LOADED") as exc1:
        pybrml.brmlInit()

    with pytest.raises(pybrml.BRMLError, match="DRIVER_NOT_LOADED") as exc2:
        pybrml.brmlInit()

    assert exc1.value.value == pybrml.BRML_ERROR_DRIVER_NOT_LOADED
    assert exc2.value.value == pybrml.BRML_ERROR_DRIVER_NOT_LOADED
    assert exc1.value is not exc2.value
    assert len(fake.calls) == 1
    assert init_calls == [True]


def test_init_and_shutdown_are_idempotent(monkeypatch):
    events = []
    lib = SimpleNamespace(
        brmlInit=lambda: events.append("init") or pybrml.BRML_SUCCESS,
        brmlShutdown=lambda: events.append("shutdown") or pybrml.BRML_SUCCESS,
    )
    fake = _FakeCDLL(lib)
    monkeypatch.setattr(pybrml, "CDLL", fake)

    pybrml.brmlInit()
    pybrml.brmlInit()
    pybrml.brmlShutdown()
    pybrml.brmlShutdown()
    pybrml.brmlInit()

    assert events == ["init", "shutdown", "init"]
    assert len(fake.calls) == 1


def test_bound_wrappers_normal_paths(monkeypatch):
    handle = pybrml.brmlDevice_t(pybrml.c_brmlDevice_t())

    def error_string(code):
        if code == pybrml.BRML_SUCCESS:
            return b"Success"
        return b""

    def get_driver_version(buf, length):
        assert length == pybrml.BRML_SYSTEM_DRIVER_VERSION_BUFFER_SIZE
        buf.value = b"2.1.0-biren"
        return pybrml.BRML_SUCCESS

    def get_count(count_ref):
        count_ref._obj.value = 4
        return pybrml.BRML_SUCCESS

    def get_handle(index, dev_ref):
        assert index == 2
        dev_ref._obj.contents = handle.contents
        return pybrml.BRML_SUCCESS

    def get_gpu_info(_dev, info_ref):
        info_ref._obj.name = b"BR100"
        info_ref._obj.id = b"gpu-id-2"
        info_ref._obj.serial = b"SN123456"
        info_ref._obj.board_id = b"BOARD-9"
        return pybrml.BRML_SUCCESS

    def get_uuid(_dev, buf, length):
        assert length == pybrml.BRML_DEVICE_UUID_BUFFER_SIZE
        buf.value = b"GPU-1234-5678"
        return pybrml.BRML_SUCCESS

    def get_pci_info(_dev, pci_ref):
        pci_ref._obj.domain = 0
        pci_ref._obj.bus = 0x3A
        pci_ref._obj.device = 0
        pci_ref._obj.function = 0
        pci_ref._obj.pciDeviceId = 0x1001
        pci_ref._obj.pciSubSystemId = 0x0001
        pci_ref._obj.busId = b"00000000:3A:00.0"
        return pybrml.BRML_SUCCESS

    def get_node_id(_dev, node_ref):
        node_ref._obj.value = 3
        return pybrml.BRML_SUCCESS

    def get_minor_number(_dev, minor_ref):
        minor_ref._obj.value = 1
        return pybrml.BRML_SUCCESS

    def get_memory_info(_dev, mem_ref):
        mem_ref._obj.total = 64 * 1024**3
        mem_ref._obj.free = 48 * 1024**3
        mem_ref._obj.used = 16 * 1024**3
        return pybrml.BRML_SUCCESS

    def get_utilization_rates(_dev, util_ref):
        util_ref._obj.gpu = 75
        util_ref._obj.memory = 25
        return pybrml.BRML_SUCCESS

    seen_sensors = []

    def get_temperature(_dev, sensor, temp_ref):
        seen_sensors.append(sensor)
        temp_ref._obj.value = 62 if sensor == pybrml.BRML_TEMPERATURE_GPU else 55
        return pybrml.BRML_SUCCESS

    def get_power_usage(_dev, power_ref):
        power_ref._obj.value = 310000
        return pybrml.BRML_SUCCESS

    def get_health_status(_dev, status_ref):
        status_ref._obj.value = pybrml.BRML_HEALTH_STATUS_WARNING
        return pybrml.BRML_SUCCESS

    lib = SimpleNamespace(
        brmlErrorString=error_string,
        brmlSystemGetDriverVersion=get_driver_version,
        brmlDeviceGetCount=get_count,
        brmlDeviceGetHandleByIndex=get_handle,
        brmlDeviceGetGpuInfo=get_gpu_info,
        brmlDeviceGetUUID=get_uuid,
        brmlDeviceGetPciInfo=get_pci_info,
        brmlDeviceGetNodeId=get_node_id,
        brmlDeviceGetMinorNumber=get_minor_number,
        brmlDeviceGetMemoryInfo=get_memory_info,
        brmlDeviceGetUtilizationRates=get_utilization_rates,
        brmlDeviceGetTemperature=get_temperature,
        brmlDeviceGetPowerUsage=get_power_usage,
        brmlDeviceGetHealthStatus=get_health_status,
    )
    monkeypatch.setattr(pybrml, "CDLL", _FakeCDLL(lib))

    assert pybrml.brmlErrorString(pybrml.BRML_SUCCESS) == "Success"
    assert pybrml.brmlErrorString(pybrml.BRML_ERROR_TIMEOUT) == "TIMEOUT"
    assert pybrml.brmlErrorString(9999) == "Unknown BRML error 9999"

    assert pybrml.brmlSystemGetDriverVersion() == "2.1.0-biren"
    assert pybrml.brmlDeviceGetCount() == 4
    dev = pybrml.brmlDeviceGetHandleByIndex(2)
    assert bool(dev)

    gpu_info = pybrml.brmlDeviceGetGpuInfo(dev)
    assert gpu_info.name == b"BR100"
    assert gpu_info.id == b"gpu-id-2"
    assert gpu_info.serial == b"SN123456"
    assert gpu_info.board_id == b"BOARD-9"

    assert pybrml.brmlDeviceGetUUID(dev) == "GPU-1234-5678"

    pci = pybrml.brmlDeviceGetPciInfo(dev)
    assert (pci.domain, pci.bus, pci.device, pci.function) == (0, 0x3A, 0, 0)
    assert (pci.pciDeviceId, pci.pciSubSystemId) == (0x1001, 0x0001)
    assert pci.busId == b"00000000:3A:00.0"

    assert pybrml.brmlDeviceGetNodeId(dev) == 3
    assert pybrml.brmlDeviceGetMinorNumber(dev) == 1

    mem = pybrml.brmlDeviceGetMemoryInfo(dev)
    assert (mem.total, mem.free, mem.used) == (64 * 1024**3, 48 * 1024**3, 16 * 1024**3)

    util = pybrml.brmlDeviceGetUtilizationRates(dev)
    assert (util.gpu, util.memory) == (75, 25)

    assert pybrml.brmlDeviceGetTemperature(dev) == 62
    assert pybrml.brmlDeviceGetTemperature(dev, pybrml.BRML_TEMPERATURE_MEMORY) == 55
    assert seen_sensors == [pybrml.BRML_TEMPERATURE_GPU, pybrml.BRML_TEMPERATURE_MEMORY]

    assert pybrml.brmlDeviceGetPowerUsage(dev) == 310000
    assert pybrml.brmlDeviceGetHealthStatus(dev) == pybrml.BRML_HEALTH_STATUS_WARNING


@pytest.mark.parametrize(
    "call",
    [
        lambda: pybrml.brmlInit(),
        lambda: pybrml.brmlErrorString(pybrml.BRML_SUCCESS),
        lambda: pybrml.brmlSystemGetDriverVersion(),
        lambda: pybrml.brmlDeviceGetCount(),
        lambda: pybrml.brmlDeviceGetHandleByIndex(0),
        lambda: pybrml.brmlDeviceGetGpuInfo(None),
        lambda: pybrml.brmlDeviceGetUUID(None),
        lambda: pybrml.brmlDeviceGetPciInfo(None),
        lambda: pybrml.brmlDeviceGetNodeId(None),
        lambda: pybrml.brmlDeviceGetMinorNumber(None),
        lambda: pybrml.brmlDeviceGetMemoryInfo(None),
        lambda: pybrml.brmlDeviceGetUtilizationRates(None),
        lambda: pybrml.brmlDeviceGetTemperature(None),
        lambda: pybrml.brmlDeviceGetPowerUsage(None),
        lambda: pybrml.brmlDeviceGetHealthStatus(None),
    ],
)
def test_missing_function_raises_function_not_found(monkeypatch, call):
    monkeypatch.setattr(pybrml, "CDLL", _FakeCDLL(SimpleNamespace()))

    with pytest.raises(pybrml.BRMLError, match="FUNCTION_NOT_FOUND") as exc_info:
        call()

    assert exc_info.value.value == pybrml.BRML_ERROR_FUNCTION_NOT_FOUND


def test_shutdown_missing_function_raises_function_not_found(monkeypatch):
    monkeypatch.setattr(pybrml, "_lib_initialized", True)
    monkeypatch.setattr(pybrml, "CDLL", _FakeCDLL(SimpleNamespace()))

    with pytest.raises(pybrml.BRMLError, match="FUNCTION_NOT_FOUND") as exc_info:
        pybrml.brmlShutdown()

    assert exc_info.value.value == pybrml.BRML_ERROR_FUNCTION_NOT_FOUND


@pytest.mark.parametrize(
    "symbol,call",
    [
        ("brmlSystemGetDriverVersion", lambda: pybrml.brmlSystemGetDriverVersion()),
        ("brmlDeviceGetCount", lambda: pybrml.brmlDeviceGetCount()),
        ("brmlDeviceGetHandleByIndex", lambda: pybrml.brmlDeviceGetHandleByIndex(0)),
        ("brmlDeviceGetGpuInfo", lambda: pybrml.brmlDeviceGetGpuInfo(None)),
        ("brmlDeviceGetUUID", lambda: pybrml.brmlDeviceGetUUID(None)),
        ("brmlDeviceGetPciInfo", lambda: pybrml.brmlDeviceGetPciInfo(None)),
        ("brmlDeviceGetNodeId", lambda: pybrml.brmlDeviceGetNodeId(None)),
        ("brmlDeviceGetMinorNumber", lambda: pybrml.brmlDeviceGetMinorNumber(None)),
        ("brmlDeviceGetMemoryInfo", lambda: pybrml.brmlDeviceGetMemoryInfo(None)),
        (
            "brmlDeviceGetUtilizationRates",
            lambda: pybrml.brmlDeviceGetUtilizationRates(None),
        ),
        ("brmlDeviceGetTemperature", lambda: pybrml.brmlDeviceGetTemperature(None)),
        ("brmlDeviceGetPowerUsage", lambda: pybrml.brmlDeviceGetPowerUsage(None)),
        ("brmlDeviceGetHealthStatus", lambda: pybrml.brmlDeviceGetHealthStatus(None)),
    ],
)
def test_nonzero_return_raises_brml_error(monkeypatch, symbol, call):
    lib = SimpleNamespace(**{symbol: lambda *_args: pybrml.BRML_ERROR_NOT_SUPPORTED})
    monkeypatch.setattr(pybrml, "CDLL", _FakeCDLL(lib))

    with pytest.raises(pybrml.BRMLError, match="NOT_SUPPORTED") as exc_info:
        call()

    assert exc_info.value.value == pybrml.BRML_ERROR_NOT_SUPPORTED


def test_shutdown_nonzero_return_raises_brml_error(monkeypatch):
    monkeypatch.setattr(pybrml, "_lib_initialized", True)
    lib = SimpleNamespace(brmlShutdown=lambda: pybrml.BRML_ERROR_IN_USE)
    monkeypatch.setattr(pybrml, "CDLL", _FakeCDLL(lib))

    with pytest.raises(pybrml.BRMLError, match="IN_USE") as exc_info:
        pybrml.brmlShutdown()

    assert exc_info.value.value == pybrml.BRML_ERROR_IN_USE
