# The fake resets the binding's private module state.
# ruff: noqa: SLF001

from __future__ import annotations as __future_annotations__

import sys
from types import SimpleNamespace

import pytest

from gpustack_runtime.detector import pyhsa

pytestmark = pytest.mark.skipif(
    sys.platform.startswith("win"),
    reason="The loader refuses Windows before it reaches the library search",
)


@pytest.fixture(autouse=True)
def _unload_library(monkeypatch):
    monkeypatch.setattr(pyhsa, "hsaLib", None)


def _record_attempts(monkeypatch, *, loadable: str | None = None) -> list[str]:
    """
    Record every library name the loader tries, serving only ``loadable``.
    """
    attempted: list[str] = []

    def load(name):
        attempted.append(name)
        if loadable is not None and name == loadable:
            return SimpleNamespace()
        msg = f"{name}: cannot open shared object file"
        raise OSError(msg)

    monkeypatch.setattr(pyhsa, "CDLL", load)
    return attempted


def test_library_search_prefers_the_driver_library_path(monkeypatch, tmp_path):
    # The runtime the toolkit bundles loads and initializes but reports no GPU
    # agent, so the directory the driver installs into -- the one
    # ROCM_SMI_LIB_PATH names -- comes before both the linker path and
    # ROCM_PATH.
    (tmp_path / "lib").mkdir()
    monkeypatch.setenv("ROCM_SMI_LIB_PATH", "/driver/lib")
    monkeypatch.setenv("ROCM_PATH", str(tmp_path))
    monkeypatch.delenv("ROCM_HOME", raising=False)
    attempted = _record_attempts(monkeypatch)

    with pytest.raises(pyhsa.HSAError):
        pyhsa._LoadHsaLibrary()

    assert attempted == [
        "/driver/lib/libhsa-runtime64.so.1",
        "/driver/lib/libhsa-runtime64.so",
        "libhsa-runtime64.so.1",
        "libhsa-runtime64.so",
        str(tmp_path / "lib" / "libhsa-runtime64.so.1"),
        str(tmp_path / "lib" / "libhsa-runtime64.so"),
    ]


def test_library_search_is_unchanged_without_a_driver_library_path(
    monkeypatch,
    tmp_path,
):
    # Nothing names a driver directory, which is every ROCm host: the order
    # the binding has always used stands.
    (tmp_path / "lib").mkdir()
    monkeypatch.delenv("ROCM_SMI_LIB_PATH", raising=False)
    monkeypatch.setenv("ROCM_PATH", str(tmp_path))
    monkeypatch.delenv("ROCM_HOME", raising=False)
    attempted = _record_attempts(monkeypatch, loadable="libhsa-runtime64.so.1")

    pyhsa._LoadHsaLibrary()

    assert attempted == ["libhsa-runtime64.so.1"]
    assert pyhsa.hsaLib is not None
