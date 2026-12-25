from __future__ import annotations

import pytest

from gpustack_runtime.detector.__types__ import _reset_identity_cache
from gpustack_runtime.detector.nvidia import (
    _reset_gpm_samples as _reset_nvidia_gpm_samples,
)
from gpustack_runtime.detector.thead import (
    _reset_gpm_samples as _reset_thead_gpm_samples,
)


@pytest.fixture(autouse=True)
def _identity_cache():
    """
    Drop the cached device identities and GPM samples around every test.

    Both caches are process wide, so a detector that populated them in one test
    would serve stale state in the next one.
    """
    _reset_identity_cache()
    _reset_nvidia_gpm_samples()
    _reset_thead_gpm_samples()
    yield
    _reset_identity_cache()
    _reset_nvidia_gpm_samples()
    _reset_thead_gpm_samples()
