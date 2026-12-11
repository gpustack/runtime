from __future__ import annotations as __future_annotations__

# Thin lifecycle wrapper around Intel's official `pyzes` (Level Zero Sysman
# bindings, https://pypi.org/project/pyzes/). Unlike other vendor bindings,
# `pyzes` dlopens `libze_loader.so.1` at import time, so the import is guarded:
# on hosts without the Level Zero loader the module still imports, and
# `zesInit()` raises the load error instead.
try:
    from pyzes import *  # noqa: F403

    _libLoadException = None
except Exception as _e:  # noqa: BLE001
    _libLoadException = _e

_libInitialized = False
_libInitializedException = None


def zesInit(flags: int = 0):
    """
    Initialize Level Zero Sysman once; later calls return the first outcome.
    """
    global _libInitialized, _libInitializedException

    if _libLoadException is not None:
        from ..__utils__ import clone_exception

        raise clone_exception(_libLoadException) from None

    if _libInitialized:
        if _libInitializedException is not None:
            from ..__utils__ import clone_exception

            raise clone_exception(_libInitializedException) from None
        return

    try:
        import pyzes

        rc = pyzes.zesInit(flags)
        if rc != pyzes.ZE_RESULT_SUCCESS:
            msg = f"zesInit failed: 0x{rc:08x}"
            raise RuntimeError(msg)  # noqa: TRY301
    except Exception as e:
        _libInitializedException = e
        raise
    finally:
        _libInitialized = True
