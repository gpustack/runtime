# The fake resets the binding's private module state.
# ruff: noqa: SLF001

from __future__ import annotations as __future_annotations__

from types import SimpleNamespace

import pytest

from gpustack_runtime.detector import pydlml


@pytest.fixture(autouse=True)
def _unload_library(monkeypatch):
    monkeypatch.setattr(pydlml, "_lib", None)
    monkeypatch.setattr(pydlml, "_lib_initialized", False)


def test_count_uses_versioned_dlml_symbol(monkeypatch):
    calls = []

    def get_count(reference):
        calls.append("nvmlDeviceGetCount_v2")
        reference._obj.value = 3
        return pydlml.NVML_SUCCESS

    library = SimpleNamespace(nvmlDeviceGetCount_v2=get_count)
    monkeypatch.setattr(pydlml, "CDLL", lambda _name: library)

    assert pydlml.nvmlDeviceGetCount() == 3
    assert calls == ["nvmlDeviceGetCount_v2"]


def test_library_name_is_dlml(monkeypatch):
    names = []
    init_calls = []

    def init():
        init_calls.append(True)
        return pydlml.NVML_SUCCESS

    monkeypatch.setattr(
        pydlml,
        "CDLL",
        lambda name: names.append(name) or SimpleNamespace(nvmlInit_v2=init),
    )

    pydlml.nvmlInit()
    pydlml.nvmlInit()

    assert names == ["libdlml.so"]
    assert init_calls == [True]


def test_driver_version_decodes_character_buffer(monkeypatch):
    def get_version(buffer, length):
        assert length == 80
        buffer.value = b"2.5.47"
        return pydlml.NVML_SUCCESS

    monkeypatch.setattr(
        pydlml,
        "CDLL",
        lambda _name: SimpleNamespace(nvmlSystemGetDriverVersion=get_version),
    )

    assert pydlml.nvmlSystemGetDriverVersion() == "2.5.47"


def test_memory_info_returns_bytes(monkeypatch):
    def get_memory(_device, reference):
        reference._obj.total = 32 * 1024**3
        reference._obj.free = 1024**3
        reference._obj.used = 31 * 1024**3
        return pydlml.NVML_SUCCESS

    monkeypatch.setattr(
        pydlml,
        "CDLL",
        lambda _name: SimpleNamespace(nvmlDeviceGetMemoryInfo=get_memory),
    )

    memory = pydlml.nvmlDeviceGetMemoryInfo(object())

    assert memory.total == 32 * 1024**3
    assert memory.free == 1024**3
    assert memory.used == 31 * 1024**3


def test_board_id_returns_unsigned_integer(monkeypatch):
    def get_board_id(_device, reference):
        reference._obj.value = 2
        return pydlml.NVML_SUCCESS

    monkeypatch.setattr(
        pydlml,
        "CDLL",
        lambda _name: SimpleNamespace(nvmlDeviceGetBoardId=get_board_id),
    )

    assert pydlml.nvmlDeviceGetBoardId(object()) == 2


def test_pci_info_uses_v3_structure(monkeypatch):
    def get_pci_info(_device, reference):
        reference._obj.busId = b"00000000:25:00.0"
        reference._obj.busIdLegacy = b"0000:25:00.0"
        return pydlml.NVML_SUCCESS

    monkeypatch.setattr(
        pydlml,
        "CDLL",
        lambda _name: SimpleNamespace(nvmlDeviceGetPciInfo_v3=get_pci_info),
    )

    pci = pydlml.nvmlDeviceGetPciInfo(object())

    assert pci.busId == b"00000000:25:00.0"
    assert pci.busIdLegacy == b"0000:25:00.0"


def test_missing_library_raises_dlml_error(monkeypatch):
    def fail_load(_name):
        msg = "missing"
        raise OSError(msg)

    monkeypatch.setattr(pydlml, "CDLL", fail_load)

    with pytest.raises(pydlml.DLMLError) as exc_info:
        pydlml.nvmlInit()

    assert exc_info.value.value == pydlml.NVML_ERROR_LIBRARY_NOT_FOUND


def test_missing_function_raises_dlml_error(monkeypatch):
    monkeypatch.setattr(pydlml, "CDLL", lambda _name: SimpleNamespace())

    with pytest.raises(pydlml.DLMLError) as exc_info:
        pydlml.nvmlDeviceGetCount()

    assert exc_info.value.value == pydlml.NVML_ERROR_FUNCTION_NOT_FOUND


def test_nonzero_return_raises_dlml_error(monkeypatch):
    monkeypatch.setattr(
        pydlml,
        "CDLL",
        lambda _name: SimpleNamespace(
            nvmlInit_v2=lambda: pydlml.NVML_ERROR_NO_PERMISSION,
        ),
    )

    with pytest.raises(pydlml.DLMLError, match="Insufficient Permissions") as exc_info:
        pydlml.nvmlInit()

    assert exc_info.value.value == pydlml.NVML_ERROR_NO_PERMISSION
