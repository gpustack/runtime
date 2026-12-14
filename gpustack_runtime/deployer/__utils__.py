from __future__ import annotations as __future_annotations__

import base64
import dataclasses
import enum
import hashlib
import json
import platform
import re
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from gpustack_runner import (
    DockerImage,
    list_backend_runners,
    parse_image,
    replace_image_with,
)

from .. import envs
from ..detector import backend_to_manufacturer, detect_backend, detect_devices
from ..detector.ascend import get_ascend_cann_variant

_RE_RFC1123_DOMAIN_NAME = re.compile(r"(?!-)[a-z0-9-]{1,63}(?<!-)")
"""
Regex for RFC1123 domain name, which must:
    - contain no more than 63 characters
    - contain only lowercase alphanumeric characters or '-'
    - start with an alphanumeric character
    - end with an alphanumeric character
"""

_RE_RFC1123_SUBDOMAIN_NAME = re.compile(
    r"(?!-)[a-z0-9-]{1,63}(?<!-)(\.(?!-)[a-z0-9-]{1,63}(?<!-))*",
)
"""
Regex for RFC1123 subdomain name, which must:
    - contain no more than 253 characters
    - contain only lowercase alphanumeric characters, '-' or '.'
    - start with an alphanumeric character
    - end with an alphanumeric character
"""

_RE_RFC1035_DOMAIN_NAME = re.compile(r"(?![0-9-])[a-zA-Z0-9_.-]{1,63}(?<![.-])")
"""
Regex for RFC1035 domain name, which must:
    - contain no more than 63 characters
    - contain only lowercase alphanumeric characters or '-'
    - start with an alphabetic character
    - end with an alphanumeric character
"""
_SENSITIVE_ENVS_SUFFIX = (
    "key",
    "keys",
    "token",
    "tokens",
    "secret",
    "secrets",
    "password",
    "passwords",
    "passwd",
    "pass",
    "credential",
    "credentials",
    "cred",
    "auth",
)
"""
Suffixes of environment variable names that are considered sensitive.
"""

HCCL_TOPO_FILE_PATH_ENV = "HCCL_TOPO_FILE_PATH"
"""
Environment variable pointing Ascend A5 HCCL workloads to their topology file.
"""


@lru_cache
def correct_runner_image(
    image: str,
    backend: str = "",
    backend_version: str = "",
) -> (str, bool):
    """
    Correct the gpustack-runner image by rendering it with the host.
    Noted, this function only corrects the backend, backend_version and backend_variant fields of the image.
    If no correction is applied, the original image will be returned.

    Generally, the image is in the format of:
    `[prefix/]gpustack-runner:{backend}{backend_version}[-backend_variant]-{service}{service_version}[-suffix]`

    - If the given image's backend is "Host", this function will detect host's backend,
      select the closest backend_version available in gpustack-runner,
      and fill in the backend, backend_version and backend_variant fields.
      If failed to detect host's backend, return the image as is.

      E.g. `HostX.Y-vllm0.10.0`, if the host is using NVIDIA CUDA 12.8,
      at the same time, if the gpustack-runner support NVIDIA CUDA 12.8 and vLLM 0.10.0,
      the image will be rendered to `gpustack/runner:cuda12.8-vllm0.10.0`.

    - If the given image's backend is not "Host", this function will detect version and variant of the given backend,
      select the closest backend_version available in gpustack-runner,
      and fill in the backend_version and backend_variant fields.
      If failed to detect version of the given backend or no available item matched the given backend version,
      use the oldest backend version in gpustack-runner.

      E.g. `cuda12.5-vllm0.10.0`, if the host is using NVIDIA CUDA 12.4,
      at the same time, if the gpustack-runner support NVIDIA CUDA 12.4 and vLLM 0.10.0,
      the image will be corrected to `gpustack/runner:cuda12.4-vllm0.10.0`.

    - If no runner is found for the given backend, service and service_version,
      return the image as is.

      E.g. `cuda12.5-vllm0.10.1`, if the gpustack-runner only support vLLM 0.10.0,
      the image will be returned as is.

    Args:
        image:
            The gpustack-runner image to correct.
        backend:
            The backend to use if the given image's backend is "Host",
            which is used fot mocking detected backend in testing.
        backend_version:
            The backend_version to use if the given image's backend is "Host",
            which is used fot mocking detected backend_version in testing.

    Returns:
        The corrected gpustack-runner image,
        and a boolean indicating whether correction was applied.

    """
    docker_image = DockerImage.from_string(image)
    if not docker_image:
        return image, False

    # If the image's backend is "Host", detect host's backend.
    # It's worth noting that we only take the first detected backend here,
    # so, if there are multiple backends in host, the other backends will be ignored.
    if docker_image.backend == "Host":
        if not backend:
            backend = _get_backend()
            if not backend:
                return image, False
        if not backend_version:
            backend_version, _ = _get_backend_version_and_variant(backend)
        docker_image.backend = backend
        docker_image.backend_version = backend_version

    # Detect version and variant of the given backend.
    backend_version, backend_variant = _get_backend_version_and_variant(
        docker_image.backend,
    )
    # Update backend_variant if detected.
    if not backend_variant and docker_image.backend == "cann":
        # Default backend_variant for CANN if not detected.
        backend_variant = "910b"
    docker_image.backend_variant = backend_variant
    # Only update backend_version if detected version is less than or equal to the one in image.
    if (
        backend_version
        and compare_versions(backend_version, docker_image.backend_version) < 0
    ):
        docker_image.backend_version = backend_version

    # Get the closest backend_version available in gpustack-runner.
    backend_version_closest = _get_runner_closest_backend_version(
        docker_image.backend,
        docker_image.service,
        docker_image.service_version,
        docker_image.backend_version,
    )
    if not backend_version_closest:
        return image, False
    # Update backend_version to the closest one.
    docker_image.backend_version = backend_version_closest

    corrected_image = str(docker_image)
    if corrected_image == image:
        return image, False

    return corrected_image, True


@lru_cache(maxsize=1)
def _get_backend() -> str:
    """
    Get the first detected backend name.

    Returns:
        The name of the backend.
        If no backend is detected, return an empty string.

    """
    backend = detect_backend()
    return backend if backend else ""


@lru_cache
def _get_backend_version_and_variant(backend: str) -> (str, str):
    """
    Get the version and variant for the specified backend name.

    Args:
        backend:
            The name of the backend.

    Returns:
        A tuple of (backend_version, backend_variant).
        If the backend is not recognized or no devices are detected, return ("", "").

    """
    version = ""
    variant = ""

    devices = detect_devices(fast=False)
    if not devices:
        return version, variant

    manufacturer = backend_to_manufacturer(backend)

    for device in devices:
        if device.manufacturer != manufacturer:
            continue
        if device.runtime_version:
            version = device.runtime_version or ""
        if backend == "cann":
            soc_name = device.appendix.get("arch_family", "")
            variant = get_ascend_cann_variant(soc_name) or ""
        break

    return version, variant


@lru_cache
def _get_runner_closest_backend_version(
    backend: str,
    service: str,
    service_version: str,
    backend_version: str = "",
) -> str | None:
    """
    Get the closest backend version that is less than or equal to the specified version in gpustack-runner.

    Args:
        backend:
            The name of the backend.
        service:
            The name of the service.
        service_version:
            The version of the service.
        backend_version:
            The version of the backend.

    Returns:
        The closest backend version.
        If not found any backend runners, return None.
        If no backend version matched, return the oldest backend version.

    """
    arch = platform.machine().lower()
    if arch == "x86_64":
        arch = "amd64"
    elif arch == "aarch64":
        arch = "arm64"

    runners = list_backend_runners(
        backend=backend,
        service=service,
        service_version=service_version,
        platform=f"linux/{arch}",
    )
    if not runners:
        return None

    default_backend_version = runners[0].versions[-1].version

    if backend_version:
        for v in runners[0].versions:
            if compare_versions(v.version, backend_version) > 0:
                continue
            return v.version

    return default_backend_version


def safe_dict(obj: Any) -> Any:
    """
    Filter out None from a dictionary or list recursively.

    Args:
        obj:
            The dictionary or list to filter.

    Returns:
        The filtered dictionary or list.

    """
    if isinstance(obj, dict):
        return {
            k: safe_dict(v)
            for k, v in obj.items()
            if v is not None and v not in ({}, [])
        }
    if isinstance(obj, list):
        return [safe_dict(i) for i in obj if i is not None and i != {}]
    if isinstance(obj, enum.Enum):
        return obj.value
    if hasattr(obj, "to_dict") and callable(obj.to_dict):
        d = obj.to_dict()
        return {
            k: safe_dict(v) for k, v in d.items() if v is not None and v not in ({}, [])
        }
    return obj


def safe_json(obj: Any, **kwargs) -> str:
    """
    Safely convert an object to a JSON string.

    Args:
        obj:
            The object to convert.
        **kwargs:
            Additional keyword arguments to pass to json.dumps.


    Returns:
        The JSON string representation of the object.

    """
    dict_data = safe_dict(obj)
    return json.dumps(dict_data, **kwargs)


def _canonicalize_spec_value(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {
            str(k): _canonicalize_spec_value(raw)
            for k, raw in obj.items()
            if raw is not None
        }
    if isinstance(obj, list | tuple):
        return [_canonicalize_spec_value(raw) for raw in obj if raw is not None]
    if isinstance(obj, set | frozenset):
        items = [_canonicalize_spec_value(raw) for raw in obj if raw is not None]
        return sorted(
            items,
            key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":")),
        )
    if isinstance(obj, enum.Enum):
        return _canonicalize_spec_value(obj.value)
    if isinstance(obj, bytes):
        return {"__bytes__": base64.b64encode(obj).decode("ascii")}
    if isinstance(obj, Path):
        return str(obj)
    if hasattr(obj, "to_dict") and callable(obj.to_dict):
        return _canonicalize_spec_value(obj.to_dict())
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return _canonicalize_spec_value(dataclasses.asdict(obj))
    return obj


def compute_container_spec_hash(
    image: str,
    create_options: dict[str, Any],
    *,
    ignored_label: str | None = None,
    **extras: Any,
) -> str:
    """
    Compute a deterministic SHA-256 digest of a container's desired creation spec.

    Args:
        image:
            The desired container image reference.
        create_options:
            The finalized container creation keyword arguments.
        ignored_label:
            Optional label key to exclude from ``create_options["labels"]`` so
            re-hashing after attaching the digest label stays idempotent.
        **extras:
            Additional container inputs that affect runtime state outside
            ``create_options`` (for example ephemeral files or pull policy).

    Returns:
        Hex-encoded SHA-256 digest representing the desired container spec.

    """
    options = dict(create_options)
    if ignored_label and isinstance(options.get("labels"), dict):
        options["labels"] = {
            k: v for k, v in options["labels"].items() if k != ignored_label
        }

    payload = _canonicalize_spec_value(
        {
            "image": image,
            "options": options,
            **extras,
        },
    )
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def safe_yaml(obj: Any, **kwargs) -> str:
    """
    Safely convert an object to a YAML string.

    Args:
        obj:
            The object to convert.
        **kwargs:
            Additional keyword arguments to pass to yaml.dump.

    Returns:
        The YAML string representation of the object.

    """
    dict_data = safe_dict(obj)
    return yaml.dump(dict_data, **kwargs)


def load_yaml_or_json(path: str | Path) -> list[dict] | dict:
    """
    Load a YAML or JSON string into to a dict.

    Args:
        path:
            The path to the CDI configuration file.

    Returns:
        The loaded dict.

    """
    if isinstance(path, str):
        path = Path(path)

    if not path.exists():
        msg = f"File not found: {path}"
        raise FileNotFoundError(msg)

    content = path.read_text(encoding="utf-8")

    if path.suffix in {".yaml", ".yml"}:
        try:
            ret = list(yaml.safe_load_all(content))
        except yaml.YAMLError as e:
            msg = f"Failed to parse YAML file: {path}"
            raise RuntimeError(msg) from e
        else:
            if len(ret) == 1:
                return ret[0]
            return ret

    if path.suffix == ".json":
        try:
            return json.loads(content)
        except json.JSONDecodeError as e:
            msg = f"Failed to parse JSON file: {path}"
            raise RuntimeError(msg) from e

    msg = f"Unsupported file format: {path.suffix}"
    raise RuntimeError(msg)


@lru_cache
def compare_versions(v1: str | None, v2: str | None) -> int:
    """
    Compare two version strings.

    Args:
        v1:
            The first version string.
        v2:
            The second version string.

    Returns:
        -1 if v1 < v2, 0 if v1 == v2, 1 if v1 > v2.

    """
    if v1 is None:
        v1 = ""
    if v2 is None:
        v2 = ""

    v1 = v1.removeprefix("v")
    v2 = v2.removeprefix("v")

    if v1 == v2:
        return 0

    parts1 = _explode(v1)
    parts2 = _explode(v2)
    diff = len(parts1) - len(parts2)
    if diff > 0:
        parts2.extend([0] * diff)
    elif diff < 0:
        parts1.extend([0] * (-diff))

    for p1, p2 in zip(parts1, parts2, strict=False):
        if isinstance(p1, list) != isinstance(p2, list):
            p1, p2 = (p1, [p2]) if isinstance(p1, list) else ([p1], p2)  # noqa: PLW2901
        if p1 < p2:
            return -1
        if p1 > p2:
            return 1
    return 0


@lru_cache
def _explode(v: str | None) -> list[int | list[int]]:
    """
    Explode a string into a list of integers and lists of codepoints.

    Args:
        v:
            The string to explode.

    Returns:
        A list of integers and lists of codepoints.

    """
    if v is None:
        return []

    v = v.replace("-", ".")
    v = v.replace("_", ".")
    v = v.replace("+", ".")

    ret = []
    for x in v.split("."):
        if x.isdigit():
            ret.append(int(x))
            continue
        if x.startswith("alpha"):
            ret.append([-3, *[ord(c) for c in x[5:]]])
        elif x.startswith("beta"):
            ret.append([-2, *[ord(c) for c in x[4:]]])
        elif x.startswith("rc"):
            ret.append([-1, *[ord(c) for c in x[2:]]])
        else:
            ret.append([ord(c) for c in x])
    return ret


def is_rfc1123_domain_name(name: str) -> bool:
    """
    Check if the given name is a valid RFC 1123 domain name.

    Args:
        name:
            The domain name to check.

    Returns:
        True if the name is a valid RFC 1123 domain name, False otherwise.

    """
    return bool(_RE_RFC1123_DOMAIN_NAME.fullmatch(name))


def validate_rfc1123_domain_name(name: str):
    """
    Validate that the given name is a valid RFC 1123 domain name.

    Args:
        name:
            The domain name to validate.

    Raises:
        ValueError:
            If the name is not a valid RFC 1123 domain name.

    """
    if not is_rfc1123_domain_name(name):
        msg = (
            f"Invalid RFC 1123 domain name: '{name}'. "
            "It must contain no more than 63 characters, "
            "contain only lowercase alphanumeric characters or '-', "
            "start with an alphanumeric character, "
            "and end with an alphanumeric character."
        )
        raise ValueError(
            msg,
        )


def is_rfc1123_subdomain_name(name: str) -> bool:
    """
    Check if the given name is a valid RFC 1123 subdomain name.

    Args:
        name:
            The subdomain name to check.

    Returns:
        True if the name is a valid RFC 1123 subdomain name, False otherwise.

    """
    return bool(_RE_RFC1123_SUBDOMAIN_NAME.fullmatch(name))


def validate_rfc1123_subdomain_name(name: str):
    """
    Validate that the given name is a valid RFC 1123 subdomain name.

    Args:
        name:
            The subdomain name to validate.

    Raises:
        ValueError:
            If the name is not a valid RFC 1123 subdomain name.

    """
    if not is_rfc1123_subdomain_name(name):
        msg = (
            f"Invalid RFC 1123 subdomain name: '{name}'. "
            "It must contain no more than 253 characters, "
            "contain only lowercase alphanumeric characters, '-' or '.', "
            "start with an alphanumeric character, "
            "and end with an alphanumeric character."
        )
        raise ValueError(
            msg,
        )


def is_rfc1035_domain_name(name: str) -> bool:
    """
    Check if the given name is a valid RFC 1035 domain name.

    Args:
        name:
            The domain name to check.

    Returns:
        True if the name is a valid RFC 1035 domain name, False otherwise:

    """
    return bool(_RE_RFC1035_DOMAIN_NAME.fullmatch(name))


def validate_rfc1035_domain_name(name: str):
    """
    Validate that the given name is a valid RFC 1035 domain name.

    Args:
        name:
            The domain name to validate.

    Raises:
        ValueError:
            If the name is not a valid RFC 1035 domain name.

    """
    if not is_rfc1035_domain_name(name):
        msg = (
            f"Invalid RFC 1035 domain name: '{name}'. "
            "It must contain no more than 63 characters, "
            "contain only alphanumeric characters, '_', '.' or '-', "
            "start with an alphabetic character, "
            "and end with an alphanumeric character."
        )
        raise ValueError(
            msg,
        )


def fnv1a_32(data: bytes | str) -> int:
    """
    Computes the FNV-1a 32-bit hash for the given bytes or str.

    Args:
        data:
            The input bytes or str to hash.

    Returns:
        The FNV-1a 32-bit hash as an integer.

    """
    if isinstance(data, str):
        data = data.encode("utf-8")

    hash_value = 0x811C9DC5

    for byte in data:
        hash_value ^= byte
        hash_value *= 0x01000193
        hash_value &= 0xFFFFFFFF

    return hash_value


def fnv1a_32_hex(data: bytes | str) -> str:
    """
    Computes the FNV-1a 32-bit hash for the given bytes or str,
    and returns it as a hexadecimal string.

    Args:
        data:
            The input bytes or str to hash.

    Returns:
        The FNV-1a 32-bit hash as a hexadecimal string.

    """
    hash_value = fnv1a_32(data)
    return f"{hash_value:08x}"


def fnv1a_64(data: bytes | str) -> int:
    """
    Computes the FNV-1a 64-bit hash for the given bytes or str.

    Args:
        data:
            The input bytes or str to hash.

    Returns:
        The FNV-1a 64-bit hash as an integer.

    """
    if isinstance(data, str):
        data = data.encode("utf-8")

    hash_value = 0xCBF29CE484222325

    for byte in data:
        hash_value ^= byte
        hash_value *= 0x100000001B3
        hash_value &= 0xFFFFFFFFFFFFFFFF

    return hash_value


def fnv1a_64_hex(data: bytes | str) -> str:
    """
    Computes the FNV-1a 64-bit hash for the given bytes or str,
    and returns it as a hexadecimal string.

    Args:
        data:
            The input bytes or str to hash.

    Returns:
        The FNV-1a 64-bit hash as a hexadecimal string.

    """
    hash_value = fnv1a_64(data)
    return f"{hash_value:016x}"


def base64_encode(data: bytes | str) -> str:
    """
    Encode bytes or str to a base64 string.

    Args:
        data:
            The input bytes or str to encode.

    Returns:
        The base64 encoded string.

    """
    if isinstance(data, str):
        data = data.encode("utf-8")

    return base64.b64encode(data).decode("ascii")


_KiB = 1 << 10
_MiB = 1 << 20
_GiB = 1 << 30
_TiB = 1 << 40


def bytes_to_human_readable(size_in_bytes: int) -> str:
    """
    Convert bytes to a human-readable string.

    Args:
        size_in_bytes:
            The size in bytes.

    Returns:
        The human-readable string.

    """
    if size_in_bytes >= _TiB:
        return f"{size_in_bytes / _TiB:.2f} TiB"
    if size_in_bytes >= _GiB:
        return f"{size_in_bytes / _GiB:.2f} GiB"
    if size_in_bytes >= _MiB:
        return f"{size_in_bytes / _MiB:.2f} MiB"
    if size_in_bytes >= _KiB:
        return f"{size_in_bytes / _KiB:.2f} KiB"
    return f"{size_in_bytes} B"


def sensitive_env_var(name: str) -> bool:
    """
    Check if the given environment variable name is considered sensitive.

    Args:
        name:
            The environment variable name to check.

    Returns:
        True if the name is considered sensitive, False otherwise.

    """
    return name.lower().endswith(_SENSITIVE_ENVS_SUFFIX)


def isexception(
    e: Exception,
    target_exception_types: type[Exception] | tuple[type[Exception], ...],
) -> bool:
    """
    Check if the given exception is caused by any of the target exception types.

    Args:
        e:
            The exception to check.
        target_exception_types:
            A tuple of target exception types.

    Returns:
        True if the exception is caused by any of the target exception types, False otherwise.

    """
    if isinstance(e, target_exception_types):
        return True

    cause = getattr(e, "__cause__", None)
    if cause and isexception(cause, target_exception_types):
        return True

    context = getattr(e, "__context__", None)
    return bool(context and isexception(context, target_exception_types))


@lru_cache
def adjust_image_with_envs(image: str) -> str:
    """
    Replace the registry and namespace of the given image
    with the default ones from environment variables if applicable.

    Args:
        image:
            The image to replace.

    Returns:
        The replaced image.

    """
    original_reg, original_ns, _, _ = parse_image(image)

    target_reg = original_reg or envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_REGISTRY
    target_ns = (
        original_ns
        if original_ns != "gpustack"
        else envs.GPUSTACK_RUNTIME_DEPLOY_DEFAULT_CONTAINER_NAMESPACE
    )

    if original_reg == target_reg and original_ns == target_ns:
        return image

    return replace_image_with(
        image,
        registry=target_reg,
        namespace=target_ns,
    )


def parse_resource_values(value: Any) -> list[str]:
    """
    Parse a container resource value into stripped non-empty tokens.

    Args:
        value:
            A container resource value such as ``"0,1"``, ``0``, ``"all"``,
            or ``None``.

    Returns:
        A list of stripped non-empty token strings. Returns an empty list
        when ``value`` is None or contains no non-empty tokens.

    """
    if value is None:
        return []
    return [x for x in (part.strip() for part in str(value).split(",")) if x]


def inject_default_env_var(
    create_options: dict[str, Any],
    name: str,
    value: str,
) -> None:
    """
    Inject a default environment variable into container creation options
    without overwriting existing entries (including explicit empty strings).

    Args:
        create_options:
            The container creation options dictionary carrying an optional
            ``environment`` mapping.
        name:
            The environment variable name to set when absent.
        value:
            The default value to assign when ``name`` is not already present.

    """
    c_envs: dict[str, str] | None = create_options.get("environment")
    if c_envs is None:
        c_envs = {}
        create_options["environment"] = c_envs
    if name not in c_envs:
        c_envs[name] = value
