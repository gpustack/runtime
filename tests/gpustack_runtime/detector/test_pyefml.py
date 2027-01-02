from __future__ import annotations as __future_annotations__

import ctypes
from ctypes import RTLD_LOCAL
from types import SimpleNamespace

import pytest

from gpustack_runtime import envs
from gpustack_runtime.detector import pyefml


@pytest.fixture(autouse=True)
def _reset_pyefml(monkeypatch):
    monkeypatch.setattr(pyefml, "_lib", None)
    monkeypatch.setattr(pyefml, "_lib_load_exception", None)
    monkeypatch.setattr(pyefml, "_lib_initialized", False)
    monkeypatch.setattr(pyefml, "_lib_init_exception", None)


class _FakeCDLL:
    def __init__(self, lib: object, accepted: set[str]):
        self.lib = lib
        self.accepted = accepted
        self.calls: list[tuple[str, int | None]] = []

    def __call__(self, path: str, mode: int | None = None):
        self.calls.append((path, mode))
        if path not in self.accepted:
            msg = f"cannot open {path}"
            raise OSError(msg)
        return self.lib


def test_constants_and_error_codes_match_header():
    assert pyefml.MAX_CHAR_BUFF_LEN == 128
    assert pyefml.EFML_MAX_CHAR_BUFF_LEN == 128
    assert pyefml.MAX_DEVICE_COUNT == 128
    assert pyefml.MAX_PROCESS_COUNT == 64

    assert pyefml.EFML_SUCCESS == 0
    assert pyefml.EFML_ERROR_UNINITIALIZED == 1
    assert pyefml.EFML_ERROR_INVALID_ARGUMENT == 2
    assert pyefml.EFML_ERROR_NOT_SUPPORTED == 3
    assert pyefml.EFML_ERROR_LIBRARY_NOT_FOUND == 4
    assert pyefml.EFML_ERROR_INVALID_ERROR_CODE == 5
    assert pyefml.EFML_ERROR_DRIVER_NOT_LOADED == 6
    assert pyefml.EFML_ERROR_GCU_LARE_PORT_NUMBER_ERR == 7
    assert pyefml.EFML_ERROR_INVALID_INPUT == 8
    assert pyefml.EFML_ERROR_FUNCTION_NOT_FOUND == 9
    assert pyefml.EFML_ERROR_OPEN_DRIVER_VERSION == 10
    assert pyefml.EFML_ERROR_DRIVER_NOT_COMPATIBLE == 11
    assert pyefml.EFML_ERROR_NO_DEVICE == 12
    assert pyefml.EFML_ERROR_DEPRECATION == 13
    assert pyefml.EFML_ERROR_TIMEOUT == 253
    assert pyefml.EFML_ERROR_FAIL == 254
    assert pyefml.EFML_ERROR_MAX == 255


def test_struct_layouts_match_c99_lp64_abi():
    dev_info = pyefml.c_efmlDeviceInfo_t
    assert ctypes.sizeof(dev_info) == 156
    assert dev_info.name.offset == 0
    assert dev_info.vendor_id.offset == 128
    assert dev_info.device_id.offset == 132
    assert dev_info.domain_id.offset == 136
    assert dev_info.bus_id.offset == 140
    assert dev_info.dev_id.offset == 144
    assert dev_info.func_id.offset == 148
    assert dev_info.logic_id.offset == 152

    pwr_info = pyefml.c_efmlDevPowerInfo_t
    assert ctypes.sizeof(pwr_info) == 8
    assert pwr_info.pwr_capability.offset == 0
    assert pwr_info.cur_pwr_consumption.offset == 4

    mem_info = pyefml.c_efmlDevMemInfo_t
    assert ctypes.sizeof(mem_info) == 16
    assert mem_info.mem_total_size.offset == 0
    assert mem_info.mem_used.offset == 8

    temp_info = pyefml.c_efmlDevThermalInfoV2_t
    assert ctypes.sizeof(temp_info) == 12
    assert temp_info.cur_asic_temp.offset == 0
    assert temp_info.cur_mem_temp.offset == 4
    assert temp_info.cur_board_temp.offset == 8

    ecc_status = pyefml.c_efmlEccStatus_t
    assert ctypes.sizeof(ecc_status) == 12
    assert ecc_status.enabled.offset == 0
    assert ecc_status.pending.offset == 1
    assert ecc_status.pdblack.offset == 2
    assert ecc_status.ecnt_sb.offset == 4
    assert ecc_status.ecnt_db.offset == 8


def test_resolve_library_paths_default_without_host_root(monkeypatch):
    monkeypatch.delenv("EFML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")

    assert pyefml._resolve_library_paths() == [
        "libefml.so.1",
        "libefml.so.2",
        "libefml.so",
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
    ]


def test_resolve_library_paths_with_host_root(monkeypatch):
    monkeypatch.delenv("EFML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "/host/")

    assert pyefml._resolve_library_paths() == [
        "libefml.so.1",
        "libefml.so.2",
        "libefml.so",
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
        "/host/usr/lib/x86_64-linux-gnu/libefml.so.1",
        "/host/usr/lib/aarch64-linux-gnu/libefml.so.1",
        "/host/usr/lib/libefml.so.1",
        "/host/usr/lib64/libefml.so.1",
        "/host/usr/lib/x86_64-linux-gnu/libefml.so",
        "/host/usr/lib/aarch64-linux-gnu/libefml.so",
        "/host/usr/lib/libefml.so",
        "/host/usr/lib64/libefml.so",
        "/host/usr/lib/libefml-arm.so",
        "/host/usr/local/efsmi/libefml.so",
    ]


def test_resolve_library_paths_with_efml_lib_path_file(monkeypatch, tmp_path):
    custom_file = tmp_path / "custom_libefml.so"
    monkeypatch.setenv("EFML_LIB_PATH", f"  {custom_file}  ")
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")

    paths = pyefml._resolve_library_paths()

    assert paths[0] == str(custom_file)
    assert paths[1:4] == ["libefml.so.1", "libefml.so.2", "libefml.so"]


def test_resolve_library_paths_with_efml_lib_path_dir(monkeypatch, tmp_path):
    monkeypatch.setenv("EFML_LIB_PATH", f" {tmp_path} ")
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")

    paths = pyefml._resolve_library_paths()

    assert paths[:3] == [
        str(tmp_path / "libefml.so.1"),
        str(tmp_path / "libefml.so.2"),
        str(tmp_path / "libefml.so"),
    ]
    assert paths[3:6] == ["libefml.so.1", "libefml.so.2", "libefml.so"]


def test_cdll_uses_rtld_local_and_search_order(monkeypatch):
    monkeypatch.delenv("EFML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    lib = SimpleNamespace(EfmlInit=lambda *_args: pyefml.EFML_SUCCESS)
    fake = _FakeCDLL(lib, {"/usr/lib/libefml.so.1"})
    monkeypatch.setattr(pyefml, "CDLL", fake)

    pyefml.EfmlInit()

    assert fake.calls == [
        ("libefml.so.1", RTLD_LOCAL),
        ("libefml.so.2", RTLD_LOCAL),
        ("libefml.so", RTLD_LOCAL),
        ("/usr/lib/x86_64-linux-gnu/libefml.so.1", RTLD_LOCAL),
        ("/usr/lib/aarch64-linux-gnu/libefml.so.1", RTLD_LOCAL),
        ("/usr/lib/libefml.so.1", RTLD_LOCAL),
    ]


def test_cached_load_failure_clones_exception_and_skips_reprobe(monkeypatch):
    monkeypatch.delenv("EFML_LIB_PATH", raising=False)
    monkeypatch.setattr(envs, "GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT", "")
    fake = _FakeCDLL(object(), set())
    monkeypatch.setattr(pyefml, "CDLL", fake)

    with pytest.raises(pyefml.EFMLError) as exc_first:
        pyefml.EfmlInit()
    first_probe_count = len(fake.calls)
    assert first_probe_count > 0

    with pytest.raises(pyefml.EFMLError) as exc_second:
        pyefml.EfmlInit()

    assert exc_first.value.value == pyefml.EFML_ERROR_LIBRARY_NOT_FOUND
    assert exc_second.value.value == pyefml.EFML_ERROR_LIBRARY_NOT_FOUND
    assert exc_first.value is not exc_second.value
    assert len(fake.calls) == first_probe_count


def test_cached_init_failure_clones_exception_and_skips_reinit(monkeypatch):
    init_calls = []

    def fail_init(no_driver):
        init_calls.append(no_driver.value)
        return pyefml.EFML_ERROR_DRIVER_NOT_LOADED

    lib = SimpleNamespace(EfmlInit=fail_init)
    monkeypatch.setattr(pyefml, "CDLL", lambda *_args, **_kwargs: lib)

    with pytest.raises(pyefml.EFMLError) as exc_first:
        pyefml.EfmlInit()

    with pytest.raises(pyefml.EFMLError) as exc_second:
        pyefml.EfmlInit()

    assert exc_first.value.value == pyefml.EFML_ERROR_DRIVER_NOT_LOADED
    assert exc_second.value.value == pyefml.EFML_ERROR_DRIVER_NOT_LOADED
    assert exc_first.value is not exc_second.value
    assert init_calls == [False]


def test_init_base_exception_does_not_mark_initialized(monkeypatch):
    attempts = []

    def flaky_init(no_driver):
        attempts.append(no_driver.value)
        if len(attempts) == 1:
            raise KeyboardInterrupt
        return pyefml.EFML_SUCCESS

    lib = SimpleNamespace(EfmlInit=flaky_init)
    monkeypatch.setattr(pyefml, "CDLL", lambda *_args, **_kwargs: lib)

    with pytest.raises(KeyboardInterrupt):
        pyefml.EfmlInit(False)

    assert pyefml._lib_initialized is False
    assert pyefml._lib_init_exception is None

    pyefml.EfmlInit(False)
    assert pyefml._lib_initialized is True
    assert attempts == [False, False]


def test_init_and_shutdown_lifecycle(monkeypatch):
    events = []

    def fake_init(no_driver):
        events.append(("init", no_driver.value))
        return pyefml.EFML_SUCCESS

    def fake_shutdown():
        events.append(("shutdown", None))

    lib = SimpleNamespace(EfmlInit=fake_init, EfmlShutdown=fake_shutdown)
    monkeypatch.setattr(pyefml, "CDLL", lambda *_args, **_kwargs: lib)

    # Shutdown before init is a no-op.
    pyefml.EfmlShutdown()
    assert events == []

    pyefml.EfmlInit(False)
    pyefml.EfmlInit(True)
    assert events == [("init", False)]

    assert pyefml.EfmlShutdown() is None
    pyefml.EfmlShutdown()
    assert events == [("init", False), ("shutdown", None)]

    pyefml.EfmlInit(True)
    assert events == [("init", False), ("shutdown", None), ("init", True)]


def test_efml_error_str():
    err = pyefml.EFMLError(pyefml.EFML_ERROR_DRIVER_NOT_LOADED)
    assert err.value == pyefml.EFML_ERROR_DRIVER_NOT_LOADED
    assert "Driver" in str(err)

    unknown = pyefml.EFMLError(1234)
    assert unknown.value == 1234
    assert "1234" in str(unknown)


def test_error_string_wrapper(monkeypatch):
    seen = {}

    def error_string(result, buf):
        seen["result"] = result.value
        assert len(buf) == pyefml.MAX_CHAR_BUFF_LEN
        buf.value = b"Driver not loaded"
        return pyefml.EFML_SUCCESS

    monkeypatch.setattr(pyefml, "_lib", SimpleNamespace(EfmlErrorString=error_string))

    assert pyefml.EfmlErrorString(pyefml.EFML_ERROR_DRIVER_NOT_LOADED) == (
        "Driver not loaded"
    )
    assert seen["result"] == pyefml.EFML_ERROR_DRIVER_NOT_LOADED


def test_driver_ver_and_access_point_wrappers(monkeypatch):
    def get_ver(buf):
        assert len(buf) == pyefml.MAX_CHAR_BUFF_LEN
        buf.value = b"1.2.3.4"
        return pyefml.EFML_SUCCESS

    def get_ap(buf):
        assert len(buf) == pyefml.MAX_CHAR_BUFF_LEN
        buf.value = b"/sys/class/enflame"
        return pyefml.EFML_SUCCESS

    monkeypatch.setattr(
        pyefml,
        "_lib",
        SimpleNamespace(
            EfmlGetDriverVer=get_ver,
            EfmlGetDriverAccessPoint=get_ap,
        ),
    )

    assert pyefml.EfmlGetDriverVer() == "1.2.3.4"
    assert pyefml.EfmlGetDriverAccessPoint() == "/sys/class/enflame"


def test_device_count_sku_uuid_and_logic_id(monkeypatch):
    def get_count(count_ref):
        count_ref._obj.value = 4
        return pyefml.EFML_SUCCESS

    def get_sku(dev_idx, buf):
        assert dev_idx.value == 2
        assert len(buf) == pyefml.MAX_CHAR_BUFF_LEN
        buf.value = b"GCU S60"
        return pyefml.EFML_SUCCESS

    def get_uuid(dev_idx, buf):
        assert dev_idx.value == 2
        assert len(buf) == pyefml.MAX_CHAR_BUFF_LEN
        buf.value = b"GCU-UUID-0002"
        return pyefml.EFML_SUCCESS

    def get_logic_id(dev_idx, logic_id_ref):
        assert dev_idx.value == 2
        logic_id_ref._obj.value = 7
        return pyefml.EFML_SUCCESS

    monkeypatch.setattr(
        pyefml,
        "_lib",
        SimpleNamespace(
            EfmlGetDevCount=get_count,
            EfmlGetDevSKU=get_sku,
            EfmlGetDevUuid=get_uuid,
            EfmlGetDevLogicId=get_logic_id,
        ),
    )

    assert pyefml.EfmlGetDevCount() == 4
    assert pyefml.EfmlGetDevSKU(2) == "GCU S60"
    assert pyefml.EfmlGetDevUuid(2) == "GCU-UUID-0002"
    assert pyefml.EfmlGetDevLogicId(2) == 7


def test_device_info_mem_dtu_temp_pwr_health_and_ecc(monkeypatch):
    def get_info(dev_idx, info_ref):
        assert dev_idx.value == 1
        info = info_ref._obj
        info.name = b"Enflame T20"
        info.vendor_id = 0x1E36
        info.device_id = 0x0010
        info.domain_id = 0
        info.bus_id = 0x25
        info.dev_id = 0
        info.func_id = 0
        info.logic_id = 1
        return pyefml.EFML_SUCCESS

    def get_mem(dev_idx, mem_ref):
        assert dev_idx.value == 1
        mem = mem_ref._obj
        mem.mem_total_size = 32768
        mem.mem_used = 4096
        return pyefml.EFML_SUCCESS

    def get_dtu(dev_idx, usage_ref):
        assert dev_idx.value == 1
        usage_ref._obj.value = 67.5
        return pyefml.EFML_SUCCESS

    def get_temp(dev_idx, temp_ref):
        assert dev_idx.value == 1
        temp = temp_ref._obj
        temp.cur_asic_temp = 55.25
        temp.cur_mem_temp = 61.5
        temp.cur_board_temp = 44.0
        return pyefml.EFML_SUCCESS

    def get_pwr(dev_idx, pwr_ref):
        assert dev_idx.value == 1
        pwr = pwr_ref._obj
        pwr.pwr_capability = 300.0
        pwr.cur_pwr_consumption = 125.5
        return pyefml.EFML_SUCCESS

    def get_health(dev_idx, health_ref):
        assert dev_idx.value == 1
        health_ref._obj.value = True
        return pyefml.EFML_SUCCESS

    def get_is_health(dev_idx, is_health_ref):
        assert dev_idx.value == 1
        is_health_ref._obj.value = False
        return pyefml.EFML_SUCCESS

    def get_ecc(dev_idx, ecc_ref):
        assert dev_idx.value == 1
        ecc = ecc_ref._obj
        ecc.enabled = True
        ecc.pending = False
        ecc.pdblack = True
        ecc.ecnt_sb = 3
        ecc.ecnt_db = 1
        return pyefml.EFML_SUCCESS

    monkeypatch.setattr(
        pyefml,
        "_lib",
        SimpleNamespace(
            EfmlGetDevInfo=get_info,
            EfmlGetDevMem=get_mem,
            EfmlGetDevDtuUsage=get_dtu,
            EfmlGetDevTempV2=get_temp,
            EfmlGetDevPwr=get_pwr,
            EfmlGetDevHealth=get_health,
            EfmlGetDevIsHealth=get_is_health,
            EfmlGetDevEccStatus=get_ecc,
        ),
    )

    info = pyefml.EfmlGetDevInfo(1)
    assert info.name == b"Enflame T20"
    assert info.vendor_id == 0x1E36
    assert info.device_id == 0x0010
    assert info.domain_id == 0
    assert info.bus_id == 0x25
    assert info.dev_id == 0
    assert info.func_id == 0
    assert info.logic_id == 1

    mem = pyefml.EfmlGetDevMem(1)
    assert mem.mem_total_size == 32768
    assert mem.mem_used == 4096

    assert pyefml.EfmlGetDevDtuUsage(1) == pytest.approx(67.5)

    temp = pyefml.EfmlGetDevTempV2(1)
    assert temp.cur_asic_temp == pytest.approx(55.25)
    assert temp.cur_mem_temp == pytest.approx(61.5)
    assert temp.cur_board_temp == pytest.approx(44.0)

    pwr = pyefml.EfmlGetDevPwr(1)
    assert pwr.pwr_capability == pytest.approx(300.0)
    assert pwr.cur_pwr_consumption == pytest.approx(125.5)

    assert pyefml.EfmlGetDevHealth(1) is True
    assert pyefml.EfmlGetDevIsHealth(1) is False

    ecc = pyefml.EfmlGetDevEccStatus(1)
    assert ecc.enabled is True
    assert ecc.pending is False
    assert ecc.pdblack is True
    assert ecc.ecnt_sb == 3
    assert ecc.ecnt_db == 1


def test_missing_function_raises_function_not_found(monkeypatch):
    monkeypatch.setattr(pyefml, "_lib", SimpleNamespace())

    with pytest.raises(pyefml.EFMLError) as exc_info:
        pyefml.EfmlGetDevCount()

    assert exc_info.value.value == pyefml.EFML_ERROR_FUNCTION_NOT_FOUND


def test_nonzero_return_raises_efml_error(monkeypatch):
    monkeypatch.setattr(
        pyefml,
        "_lib",
        SimpleNamespace(
            EfmlGetDevCount=lambda _count_ref: pyefml.EFML_ERROR_NOT_SUPPORTED,
        ),
    )

    with pytest.raises(pyefml.EFMLError) as exc_info:
        pyefml.EfmlGetDevCount()

    assert exc_info.value.value == pyefml.EFML_ERROR_NOT_SUPPORTED
