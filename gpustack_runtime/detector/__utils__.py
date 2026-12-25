from __future__ import annotations as __future_annotations__

import contextlib
import copy
import os
import posixpath
import re
import shutil
import subprocess
import sys
import tempfile
import uuid
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any

from gpustack_runtime import envs

from .__types__ import TopologyDistanceEnum

if TYPE_CHECKING:
    from ..deployer.__hostfs__ import ReadOnlyHostFS


def clone_exception(exc: BaseException) -> BaseException:
    """
    Build a fresh copy of an exception, without its traceback or chaining state.

    The detector library wrappers cache the init failure and re-raise it on every
    subsequent call to fail fast. Re-raising the *same* object is a memory leak:
    CPython appends a new frame to its ``__traceback__`` on each raise, and those
    frames retain the caller's locals indefinitely (gpustack/gpustack#5342).

    Cloning via ``BaseException.__new__`` preserves the original type and
    attributes regardless of the class's constructor signature -- some binding
    error types take an error code and leave ``args`` empty (e.g. amdsmi's
    ``AmdSmiLibraryException``), so ``type(exc)(*exc.args)`` cannot reconstruct them.

    Args:
        exc:
            The exception to clone.

    Returns:
        A fresh exception of the same type, carrying the same args and attributes
        but no traceback or ``__cause__``/``__context__`` chain.

    """
    try:
        clone = BaseException.__new__(type(exc))
        clone.args = exc.args
        # Copy instance state (custom attributes, and __notes__ if any live here too).
        # Guard against exotic exception types that don't expose __dict__.
        if hasattr(exc, "__dict__"):
            clone.__dict__.update(exc.__dict__)
    except TypeError:
        # C-level BaseException subclasses with custom layouts (e.g. OSError,
        # ImportError) reject BaseException.__new__; fall back to shallow copy.
        clone = copy.copy(exc)
        clone.__traceback__ = None
        clone.__cause__ = None
        clone.__context__ = None
    return clone


@dataclass
class PCIDevice:
    address: str
    """
    Address of the PCI device.
    """
    class_: str
    """
    Class of the PCI device.
    """
    vendor: str
    """
    Vendor ID of the PCI device.
    """
    path: str
    """
    Path to the PCI device in sysfs.
    """
    root: str
    """
    Root of the PCI device.
    """
    config: bytes
    """
    Device ID of the PCI device.
    """
    switches: list[str]
    """
    Switches of the PCI device.
    """


_PCI_BDF_RE = re.compile(
    r"^(?:"
    r"(?P<domain>[0-9a-fA-F]{1,8}):(?P<bus>[0-9a-fA-F]{1,2}):(?P<dev>[0-9a-fA-F]{1,2})(?:\.(?P<func>[0-9a-fA-F]))?"
    r"|"
    r"(?P<bus_nd>[0-9a-fA-F]{1,2}):(?P<dev_nd>[0-9a-fA-F]{1,2})\.(?P<func_nd>[0-9a-fA-F])"
    r")$",
)


def normalize_pci_bdf(bdf: str | bytes | None) -> str | None:
    """
    Normalize a PCI BDF address to canonical ``dddd:bb:dd.f`` lowercase form.

    Accepts ``str`` or ``bytes`` addresses with or without a leading domain
    (for example ``07:00.0``, ``0000:07:00.0``, ``0000:07:00``, or 8-digit
    NVML domains such as ``00000000:07:00.0``).

    Args:
        bdf:
            The PCI BDF string or bytes to normalize.

    Returns:
        The normalized BDF string, or None if the input is empty or invalid.

    """
    if bdf is None:
        return None
    if isinstance(bdf, bytes):
        bdf = bdf.decode("utf-8", errors="ignore")
    if not isinstance(bdf, str):
        return None

    matched = _PCI_BDF_RE.match(bdf.strip())
    if not matched:
        return None

    if matched.group("domain") is not None:
        domain = int(matched.group("domain"), 16)
        bus = int(matched.group("bus"), 16)
        dev = int(matched.group("dev"), 16)
        func = int(matched.group("func") or "0", 16)
    else:
        domain = 0
        bus = int(matched.group("bus_nd"), 16)
        dev = int(matched.group("dev_nd"), 16)
        func = int(matched.group("func_nd"), 16)

    if bus > 0xFF or dev > 0x1F or func > 0x7:
        return None

    return f"{domain:04x}:{bus:02x}:{dev:02x}.{func:x}"


def get_pci_devices(
    address: list[str] | str | None = None,
    vendor: list[str] | str | None = None,
    class_prefix: list[str] | str | None = None,
    sysfs_root: str = "/sys",
) -> list[PCIDevice]:
    """
    Get PCI devices.

    Args:
        address: List of PCI addresses or a single address to filter by.
        vendor: List of vendor IDs or a single vendor ID to filter by.
        class_prefix: List of class prefix or a single class prefix to filter by, default is ["0x03", "0x12"].
            Pass an empty list to disable class filtering.
        sysfs_root: Sysfs mount root, defaults to "/sys".

    Returns:
        List of PCIDevice objects.

    """
    pci_devices = []
    sysfs_pci_path = Path(sysfs_root) / "bus" / "pci" / "devices"
    if not sysfs_pci_path.exists():
        return pci_devices

    if class_prefix is None:
        class_prefix = []
        for prefix in envs.GPUSTACK_RUNTIME_DETECT_PCI_CLASS_PREFIXES:
            if prefix:
                class_prefix.append(f"0x{prefix.lower()}")

    if address and isinstance(address, str):
        address = [address]
    if address:
        address = [addr.lower() for addr in address]
    if vendor and isinstance(vendor, str):
        vendor = [vendor]
    if class_prefix and isinstance(class_prefix, str):
        class_prefix = [class_prefix]

    sysfs_pci_resolved = sysfs_pci_path.resolve()

    for dev_path in sysfs_pci_path.iterdir():
        dev_address = dev_path.name.lower()
        if address and dev_address not in address:
            continue

        dev_class = None
        dev_class_file = dev_path / "class"
        if dev_class_file.exists():
            with contextlib.suppress(OSError), dev_class_file.open("rb") as cf:
                dev_class = cf.read().strip()
                if type(dev_class) is bytes:
                    dev_class = dev_class.decode(errors="ignore").lower()
        if not dev_class or (
            class_prefix and not any(dev_class.startswith(cls) for cls in class_prefix)
        ):
            continue

        dev_vendor = None
        dev_vendor_file = dev_path / "vendor"
        if dev_vendor_file.exists():
            with contextlib.suppress(OSError), dev_vendor_file.open("r") as vf:
                dev_vendor = vf.read().strip()
                if type(dev_vendor) is bytes:
                    dev_vendor = dev_vendor.decode(errors="ignore").lower()
        if not dev_vendor or (vendor and dev_vendor not in vendor):
            continue

        dev_config = None
        dev_config_file = dev_path / "config"
        if dev_config_file.exists():
            with contextlib.suppress(OSError), dev_config_file.open("rb") as cf:
                dev_config = cf.read().strip()
        if not dev_config:
            continue

        dev_path_resolved = dev_path.resolve()
        dev_switches = []
        dev_root = dev_path_resolved.parent
        while (
            dev_root not in (sysfs_pci_path, sysfs_pci_resolved)
            and dev_root.parent != dev_root
            and dev_root.name.count(":") == 2
        ):
            dev_switches.append(dev_root.name)
            dev_root = dev_root.parent

        pci_devices.append(
            PCIDevice(
                address=dev_address,
                class_=dev_class,
                vendor=dev_vendor,
                path=str(dev_path_resolved),
                root=dev_root.name,
                config=dev_config,
                switches=dev_switches,
            ),
        )

    return pci_devices


def _load_pci_devices_by_bdf(
    bdfs: list[str],
    sysfs_root: str = "/sys",
) -> dict[str, PCIDevice]:
    """
    Resolve PCI devices for a set of normalized BDF addresses from sysfs.

    Uses ``get_pci_devices`` first and falls back to resolving sysfs PCI
    device paths directly when optional files such as ``config`` are absent.
    """
    unique_bdfs = sorted(set(bdfs))
    if not unique_bdfs:
        return {}

    result: dict[str, PCIDevice] = {}
    for dev in get_pci_devices(
        address=unique_bdfs,
        class_prefix=[],
        sysfs_root=sysfs_root,
    ):
        norm = normalize_pci_bdf(dev.address)
        if norm:
            result[norm] = dev

    missing = [bdf for bdf in unique_bdfs if bdf not in result]
    if not missing:
        return result

    sysfs_pci_path = Path(sysfs_root) / "bus" / "pci" / "devices"
    if not sysfs_pci_path.exists():
        return result
    sysfs_pci_resolved = sysfs_pci_path.resolve()

    for bdf in missing:
        dev_path = sysfs_pci_path / bdf
        if not dev_path.exists():
            continue
        try:
            dev_path_resolved = dev_path.resolve()
        except OSError:
            continue
        dev_switches: list[str] = []
        dev_root = dev_path_resolved.parent
        while (
            dev_root not in (sysfs_pci_path, sysfs_pci_resolved)
            and dev_root.parent != dev_root
            and dev_root.name.count(":") == 2
        ):
            dev_switches.append(dev_root.name)
            dev_root = dev_root.parent
        result[bdf] = PCIDevice(
            address=bdf,
            class_="",
            vendor="",
            path=str(dev_path_resolved),
            root=dev_root.name,
            config=b"",
            switches=dev_switches,
        )

    return result


def _extract_host_pci_switches_and_root(
    resolved_path: str,
    stop_paths: set[str],
) -> tuple[list[str], str]:
    switches: list[str] = []
    parent = posixpath.dirname(resolved_path.rstrip("/"))
    while parent and parent != "/" and parent not in stop_paths:
        name = posixpath.basename(parent)
        if name.count(":") != 2:
            break
        switches.append(name)
        next_parent = posixpath.dirname(parent)
        if next_parent == parent:
            break
        parent = next_parent
    return switches, posixpath.basename(parent) if parent != "/" else ""


def _load_pci_devices_by_bdf_hostfs(
    bdfs: list[str],
    hfs: ReadOnlyHostFS,
    sysfs_root: str = "/sys",
) -> dict[str, PCIDevice]:
    """
    Resolve PCI devices for a set of normalized BDF addresses strictly inside
    a confined ``ReadOnlyHostFS`` instance.
    """
    unique_bdfs = sorted(set(bdfs))
    if not unique_bdfs:
        return {}

    sysfs_prefix = "/" + sysfs_root.strip("/") if sysfs_root.strip("/") else "/sys"
    sysfs_pci_path = f"{sysfs_prefix}/bus/pci/devices"
    try:
        sysfs_pci_resolved = hfs.realpath(sysfs_pci_path)
    except (OSError, ValueError):
        return {}

    stop_paths = {sysfs_pci_path, sysfs_pci_resolved}
    result: dict[str, PCIDevice] = {}
    for bdf in unique_bdfs:
        try:
            resolved = hfs.realpath(f"{sysfs_pci_path}/{bdf}")
        except (OSError, ValueError):
            continue
        switches, root = _extract_host_pci_switches_and_root(resolved, stop_paths)
        result[bdf] = PCIDevice(
            address=bdf,
            class_="",
            vendor="",
            path=resolved,
            root=root,
            config=b"",
            switches=switches,
        )
    return result


def _read_pci_numa_node(
    dev: PCIDevice,
    sysfs_root: str = "/sys",
    hfs: ReadOnlyHostFS | None = None,
) -> int | None:
    """
    Read the NUMA node integer for a PCI device from sysfs, returning None when
    unavailable or negative (``-1``).
    """
    if hfs is not None:
        sysfs_prefix = "/" + sysfs_root.strip("/") if sysfs_root.strip("/") else "/sys"
        for host_path in (
            f"{dev.path.rstrip('/')}/numa_node",
            f"{sysfs_prefix}/bus/pci/devices/{dev.address}/numa_node",
        ):
            try:
                raw = (
                    hfs.read_regular_file(host_path, 64)
                    .decode("utf-8", errors="ignore")
                    .strip()
                )
                val = int(raw)
            except (OSError, ValueError):
                continue
            return val if val >= 0 else None
        return None

    candidates = [
        Path(dev.path) / "numa_node",
        Path(sysfs_root) / "bus" / "pci" / "devices" / dev.address / "numa_node",
    ]
    for path in candidates:
        try:
            raw = path.read_text(encoding="utf-8").strip()
            val = int(raw)
        except (OSError, ValueError):
            continue
        return val if val >= 0 else None
    return None


def _normalize_pci_device_map(
    pci_devices: dict[str, PCIDevice] | list[PCIDevice],
) -> dict[str, PCIDevice]:
    dev_map: dict[str, PCIDevice] = {}
    if isinstance(pci_devices, list):
        for dev in pci_devices:
            norm = normalize_pci_bdf(dev.address)
            if norm:
                dev_map[norm] = dev
    else:
        for key, dev in pci_devices.items():
            norm = normalize_pci_bdf(key) or normalize_pci_bdf(dev.address)
            if norm:
                dev_map[norm] = dev
    return dev_map


def _compute_pci_device_distance(
    norm_a: str | None,
    norm_b: str | None,
    dev_map: dict[str, PCIDevice],
    sysfs_root: str = "/sys",
    hfs: ReadOnlyHostFS | None = None,
) -> int:
    if not norm_a or not norm_b:
        return int(TopologyDistanceEnum.UNK)

    dev_a = dev_map.get(norm_a)
    dev_b = dev_map.get(norm_b)
    if dev_a is None or dev_b is None:
        return int(TopologyDistanceEnum.UNK)

    if norm_a == norm_b:
        return int(TopologyDistanceEnum.SELF)

    score = compare_pci_devices(dev_a, dev_b)
    if score > 0:
        if dev_a.switches:
            return int(TopologyDistanceEnum.PIX)
        return int(TopologyDistanceEnum.PHB)
    if score == 0:
        if set(dev_a.switches) & set(dev_b.switches):
            return int(TopologyDistanceEnum.PXB)
        return int(TopologyDistanceEnum.PHB)

    numa_a = _read_pci_numa_node(dev_a, sysfs_root=sysfs_root, hfs=hfs)
    numa_b = _read_pci_numa_node(dev_b, sysfs_root=sysfs_root, hfs=hfs)
    if numa_a is not None and numa_a == numa_b:
        return int(TopologyDistanceEnum.NODE)
    return int(TopologyDistanceEnum.SYS)


def get_pci_device_distance(
    bdf_a: str | None,
    bdf_b: str | None,
    pci_devices: dict[str, PCIDevice] | list[PCIDevice] | None = None,
    sysfs_root: str = "/sys",
    host_root: str | None = None,
) -> int:
    """
    Compute the PCIe topology distance between two PCI devices by their BDFs.

    Returns integer values compatible with ``TopologyDistanceEnum``:
    ``SELF`` (0), ``PIX`` (10), ``PXB`` (20), ``PHB`` (30), ``NODE`` (40),
    ``SYS`` (50), or ``UNK`` (100) when either BDF is invalid or unresolvable.

    Args:
        bdf_a:
            The first PCI device BDF (with or without leading domain).
        bdf_b:
            The second PCI device BDF (with or without leading domain).
        pci_devices:
            Optional pre-loaded PCI devices (mapping or list) to avoid rescanning sysfs.
        sysfs_root:
            Sysfs path relative to ``host_root`` (or local filesystem when
            ``host_root`` is None), defaults to ``"/sys"``.
        host_root:
            Optional host root mount prefix inspected via ``ReadOnlyHostFS``.

    Returns:
        An integer distance matching ``TopologyDistanceEnum``.

    """
    norm_a = normalize_pci_bdf(bdf_a)
    norm_b = normalize_pci_bdf(bdf_b)
    if not norm_a or not norm_b:
        return int(TopologyDistanceEnum.UNK)

    if host_root is not None:
        # Break circular import between detector and deployer packages.
        from ..deployer.__hostfs__ import open_host_root  # noqa: PLC0415

        try:
            with open_host_root(host_root) as hfs:
                dev_map = (
                    _load_pci_devices_by_bdf_hostfs(
                        [norm_a, norm_b],
                        hfs,
                        sysfs_root=sysfs_root,
                    )
                    if pci_devices is None
                    else _normalize_pci_device_map(pci_devices)
                )
                return _compute_pci_device_distance(
                    norm_a,
                    norm_b,
                    dev_map,
                    sysfs_root=sysfs_root,
                    hfs=hfs,
                )
        except (OSError, ValueError):
            return int(TopologyDistanceEnum.UNK)

    dev_map = (
        _load_pci_devices_by_bdf([norm_a, norm_b], sysfs_root=sysfs_root)
        if pci_devices is None
        else _normalize_pci_device_map(pci_devices)
    )
    return _compute_pci_device_distance(
        norm_a,
        norm_b,
        dev_map,
        sysfs_root=sysfs_root,
    )


def compute_gpu_nic_distances(
    gpu_bdfs: list[str | None],
    nic_bdfs: list[str | None],
    sysfs_root: str = "/sys",
    host_root: str | None = None,
) -> list[list[int]]:
    """
    Compute the GPU-to-NIC PCIe topology distance matrix via sysfs.

    Args:
        gpu_bdfs:
            Ordered list of GPU PCI BDF addresses.
        nic_bdfs:
            Ordered list of RDMA NIC PCI BDF addresses.
        sysfs_root:
            Sysfs path relative to ``host_root`` (or local filesystem when
            ``host_root`` is None), defaults to ``"/sys"``.
        host_root:
            Optional host root mount prefix inspected via ``ReadOnlyHostFS``.

    Returns:
        A 2D matrix of shape ``len(gpu_bdfs) x len(nic_bdfs)`` containing
        ``TopologyDistanceEnum`` integer distances.

    """
    if not gpu_bdfs:
        return []
    if not nic_bdfs:
        return [[] for _ in gpu_bdfs]

    norm_gpus = [normalize_pci_bdf(raw) for raw in gpu_bdfs]
    norm_nics = [normalize_pci_bdf(raw) for raw in nic_bdfs]
    all_bdfs = [bdf for bdf in (*norm_gpus, *norm_nics) if bdf]

    if host_root is not None:
        # Break circular import between detector and deployer packages.
        from ..deployer.__hostfs__ import open_host_root  # noqa: PLC0415

        try:
            with open_host_root(host_root) as hfs:
                dev_map = _load_pci_devices_by_bdf_hostfs(
                    all_bdfs,
                    hfs,
                    sysfs_root=sysfs_root,
                )
                return [
                    [
                        _compute_pci_device_distance(
                            gpu_bdf,
                            nic_bdf,
                            dev_map,
                            sysfs_root=sysfs_root,
                            hfs=hfs,
                        )
                        for nic_bdf in norm_nics
                    ]
                    for gpu_bdf in norm_gpus
                ]
        except (OSError, ValueError):
            return [[int(TopologyDistanceEnum.UNK)] * len(nic_bdfs) for _ in gpu_bdfs]

    dev_map = _load_pci_devices_by_bdf(all_bdfs, sysfs_root=sysfs_root)
    return [
        [
            _compute_pci_device_distance(
                gpu_bdf,
                nic_bdf,
                dev_map,
                sysfs_root=sysfs_root,
            )
            for nic_bdf in norm_nics
        ]
        for gpu_bdf in norm_gpus
    ]


def compare_pci_devices(
    dev_a: PCIDevice | None,
    dev_b: PCIDevice | None,
) -> int:
    """
    Compare two PCI devices.

    Args:
        dev_a:
            The first PCI device.
        dev_b:
            The second PCI device.

    Returns:
        -1 if devices have different roots,
        0 if devices have the same root but different switches,
        1 if devices have the same root and same switches.

    """
    if dev_a and dev_b:
        is_same_root = dev_a.root == dev_b.root
        is_same_switch = is_same_root and len(dev_a.switches) == len(dev_b.switches)
        if is_same_switch:
            for sw_a, sw_b in zip(dev_a.switches, dev_b.switches, strict=False):
                if sw_a != sw_b:
                    is_same_switch = False
                    break
        if is_same_switch:
            return 1
        if is_same_root:
            return 0
    return -1


@dataclass
class DeviceFile:
    path: str
    """
    Path to the device file.
    """
    number: int | None = None
    """
    Number of the device file.
    """


def get_device_files(pattern: str, directory: Path | str = "/dev") -> list[DeviceFile]:
    r"""
    Get device files with the given pattern.

    Args:
        pattern:
            Pattern of the device files to search for.
            Pattern must include a regex group for the number,
            e.g nvidia(?P<number>\d+).
        directory:
            Directory to search for device files,
            e.g /dev.

    Returns:
        List of DeviceFile objects.

    """
    if "(?P<number>" not in pattern:
        msg = "Pattern must include a regex group for the number, e.g nvidia(?P<number>\\d+)."
        raise ValueError(msg)

    if isinstance(directory, str):
        directory = Path(directory)

    device_files = []
    if not directory.exists():
        return device_files

    regex = re.compile(f"^{directory!s}/{pattern}$")
    for file_path in directory.iterdir():
        matched = regex.match(str(file_path))
        if not matched:
            continue
        file_number = matched.group("number")
        try:
            file_number = int(file_number)
        except ValueError:
            file_number = None
        device_files.append(
            DeviceFile(
                path=str(file_path),
                number=file_number,
            ),
        )

    # Sort by number in ascending order, None values at the end
    return sorted(
        device_files,
        key=lambda df: (df.number is None, df.number),
    )


def support_command(command: str) -> bool:
    """
    Determine whether a command is available.

    Args:
        command:
            The name of the command to check.

    Returns:
        True if the command is available, False otherwise.

    """
    return shutil.which(command) is not None


def execute_shell_command(command: str, cwd: str | None = None) -> str | None:
    """
    Execute a shell command and return its output.

    Args:
        command:
            The command to run.
        cwd:
            The working directory to run the command in, or None to use a temporary directory.

    Returns:
        The output of the command.

    Raises:
        If the command fails or returns a non-zero exit code.

    """
    if cwd is None:
        cwd = tempfile.gettempdir()

    command = command.strip()
    if not command:
        msg = "Command is empty"
        raise ValueError(msg)

    try:
        result = subprocess.run(  # noqa: S602
            command,
            capture_output=True,
            check=False,
            shell=True,
            text=True,
            cwd=cwd,
            encoding="utf-8",
        )
    except Exception as e:
        msg = f"Failed to run command '{command}'"
        raise RuntimeError(msg) from e
    else:
        if result.returncode != 0:
            msg = f"Unexpected result: {result}"
            raise RuntimeError(msg)

        return result.stdout


def execute_command(command: list[str], cwd: str | None = None) -> str | None:
    """
    Execute a command and return its output.

    Args:
        command:
            The command to run.
        cwd:
            The working directory to run the command in, or None to use a temporary directory.

    Returns:
        The output of the command.

    Raises:
        If the command fails or returns a non-zero exit code.

    """
    if cwd is None:
        cwd = tempfile.gettempdir()

    if not command:
        msg = "Command list is empty"
        raise ValueError(msg)

    try:
        result = subprocess.run(  # noqa: S603
            command,
            capture_output=True,
            check=False,
            text=True,
            cwd=cwd,
            encoding="utf-8",
        )
    except Exception as e:
        msg = f"Failed to run command '{command}'"
        raise RuntimeError(msg) from e
    else:
        if result.returncode != 0:
            msg = f"Unexpected result: {result}"
            raise RuntimeError(msg)

        return result.stdout


def safe_int(value: Any, default: int = 0) -> int:
    """
    Safely convert a value to int.

    Args:
        value:
            The value to convert.
        default:
            The default value to return if conversion fails.

    Returns:
        The converted int value, or 0 if conversion fails.

    """
    if value is None:
        return default
    if isinstance(value, int):
        return value
    try:
        return int(value)
    except (ValueError, TypeError):
        return default


def safe_float(value: Any, default: float = 0.0) -> float:
    """
    Safely convert a value to float.

    Args:
        value:
            The value to convert.
        default:
            The default value to return if conversion fails.

    Returns:
        The converted float value, or 0.0 if conversion fails.

    """
    if value is None:
        return default
    if isinstance(value, float):
        return value
    try:
        return float(value)
    except (ValueError, TypeError):
        return default


def safe_bool(value: Any, default: bool = False) -> bool:
    """
    Safely convert a value to bool.

    Args:
        value:
            The value to convert.
        default:
            The default value to return if conversion fails.

    Returns:
        The converted bool value, or False if conversion fails.

    """
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        value_lower = value.strip().lower()
        if value_lower in ("true", "1", "yes", "on"):
            return True
        if value_lower in ("false", "0", "no", "off"):
            return False
    try:
        return bool(value)
    except (ValueError, TypeError):
        return default


def safe_str(value: Any, default: str = "") -> str:
    """
    Safely convert a value to str.

    Args:
        value:
            The value to convert.
        default:
            The default value to return if conversion fails.

    Returns:
        The converted str value, or an empty string if conversion fails.

    """
    if value is None:
        return default
    if isinstance(value, str):
        return value
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8", errors="ignore")
        except (ValueError, TypeError):
            return default
    try:
        return str(value)
    except (ValueError, TypeError):
        return default


def kibibyte_to_mebibyte(value: int) -> int:
    """
    Convert KiB to MiB.

    Args:
        value:
            The value in kilobytes.

    Returns:
        The value in MiB, or 0 if the input is None or negative.

    """
    if value is None or value < 0:
        return 0

    try:
        return value >> 10
    except (ValueError, TypeError, OverflowError):
        return 0


def byte_to_mebibyte(value: int) -> int:
    """
    Convert bytes to MiB.

    Args:
        value:
            The value in bytes.

    Returns:
        The value in MiB, or 0 if the input is None or negative.

    """
    if value is None or value < 0:
        return 0

    try:
        return value >> 20
    except (ValueError, TypeError, OverflowError):
        return 0


def stringify_uuid(data: bytes) -> str:
    """
    Convert a UUID in bytes to a string representation.

    Args:
        data:
            The UUID in bytes.

    Returns:
        The string representation of the UUID.

    """
    return str(uuid.UUID(bytes=data))


def get_brief_version(version: str | None) -> str | None:
    """
    Get a brief version string,
    e.g., "11.2.152" -> "11.2".

    Args:
        version:
            The full version string.

    Returns:
        The brief version string, or None if the input is None or empty.

    """
    if not version:
        return None

    splits = version.split(".", 3)
    if len(splits) >= 2:
        return ".".join(splits[:2])
    if len(splits) == 1:
        return splits[0]
    return None


def get_utilization(used: int | None, total: int | None) -> float:
    """
    Calculate utilization percentage.

    Args:
        used:
            The used value.
        total:
            The total value.

    Returns:
        The utilization percentage, rounded to two decimal places.

    """
    if used is None or total is None or used < 0 or total <= 0:
        return 0.0
    try:
        result = (used / total) * 100
    except (OverflowError, ZeroDivisionError):
        return 0.0
    return round(result, 2)


def get_memory() -> tuple[int, int]:
    """
    Get total and used memory in MiB on Linux systems.
    Refer to https://docs.nvidia.com/dgx/dgx-spark/known-issues.html.

    Returns:
        A tuple containing total and used memory in MiB.
        If unable to read /proc/meminfo, returns (0, 0).

    """
    try:
        with Path("/proc/meminfo").open() as f:
            mem_total_kb = -1
            mem_available_kb = -1
            swap_total_kb = -1
            swap_free_kb = -1
            huge_tlb_total_pages = -1
            huge_tlb_free_pages = -1
            huge_tlb_page_size = -1

            for line in f:
                line = line.strip()  # noqa: PLW2901

                if line.startswith("MemTotal:"):
                    with contextlib.suppress(ValueError, IndexError):
                        mem_total_kb = int(line.split()[1])
                elif line.startswith("MemAvailable:"):
                    with contextlib.suppress(ValueError, IndexError):
                        mem_available_kb = int(line.split()[1])
                elif line.startswith("SwapTotal:"):
                    with contextlib.suppress(ValueError, IndexError):
                        swap_total_kb = int(line.split()[1])
                elif line.startswith("SwapFree:"):
                    with contextlib.suppress(ValueError, IndexError):
                        swap_free_kb = int(line.split()[1])
                elif line.startswith("HugePages_Total:"):
                    with contextlib.suppress(ValueError, IndexError):
                        huge_tlb_total_pages = int(line.split()[1])
                elif line.startswith("HugePages_Free:"):
                    with contextlib.suppress(ValueError, IndexError):
                        huge_tlb_free_pages = int(line.split()[1])
                elif line.startswith("Hugepagesize:"):
                    with contextlib.suppress(ValueError, IndexError):
                        huge_tlb_page_size = int(line.split()[1])

                if (
                    mem_total_kb != -1
                    and mem_available_kb != -1
                    and swap_total_kb != -1
                    and swap_free_kb != -1
                    and huge_tlb_total_pages != -1
                    and huge_tlb_free_pages != -1
                    and huge_tlb_page_size != -1
                ):
                    break

            if huge_tlb_total_pages not in (0, -1):
                mem_available_kb = huge_tlb_free_pages * huge_tlb_page_size
                swap_free_kb = 0

            mem_total_kb = mem_total_kb + swap_total_kb
            mem_available_kb = mem_available_kb + swap_free_kb
            mem_used_kb = mem_total_kb - mem_available_kb

            return (
                kibibyte_to_mebibyte(mem_total_kb),
                kibibyte_to_mebibyte(mem_used_kb),
            )

    except OSError:
        return 0, 0


@lru_cache(maxsize=1)
def get_bits_size() -> int:
    """
    Get the system bit size.

    Returns:
        The system bit size (32 or 64).

    """
    if sys.maxsize > 2**32:
        return 64
    return 32


@lru_cache(maxsize=1)
def get_cpu_size():
    """
    Get the number of CPUs.

    Returns:
        The number of CPUs available.

    """
    n_proc = os.cpu_count()
    if n_proc:
        return n_proc

    return os.sysconf("SC_NPROCESSORS_CONF")


@lru_cache(maxsize=1)
def get_cpuset_size() -> int:
    """
    Get the CPU set size.

    Returns:
        The number of the available CPU set size.

    """
    n_cpus = get_cpu_size()
    n_bits = get_bits_size()
    return (n_cpus + n_bits) // n_bits


@lru_cache(maxsize=1)
def get_numa_node_size():
    """
    Get the number of NUMA nodes.

    Returns:
        The number of NUMA nodes available.

    """
    max_node = 0

    with contextlib.suppress(Exception):
        with Path("/sys/devices/system/node/possible").open("r") as f:
            s = f.read().strip()
        for part in s.split(","):
            if "-" in part:
                _, hi = part.split("-")
                max_node = max(max_node, int(hi))
            else:
                max_node = max(max_node, int(part))

    return max_node + 1


@lru_cache(maxsize=1)
def get_numa_nodeset_size() -> int:
    """
    Get the NUMA node set size.

    Returns:
        The number of the available NUMA node set size.

    """
    n_nodes = get_numa_node_size()
    n_bits = get_bits_size()

    return (n_nodes + n_bits) // n_bits


@lru_cache(maxsize=1)
def get_cpu_numa_node_mapping() -> list[int | None]:
    """
    Map CPU cores to NUMA nodes.
    The index corresponds to the CPU core number,
    and the value is the NUMA node the core belongs to.

    Returns:
        A list mapping CPU cores to NUMA nodes.
        If failed to detect the NUMA node of a CPU core, its corresponding value is `None`.

    """
    n_cpus = get_cpu_size()
    n_nodes = get_numa_node_size()

    mapping: list[int | None] = [None] * n_cpus
    for i in range(n_nodes):
        with contextlib.suppress(Exception):
            with Path(f"/sys/devices/system/node/node{i}/cpulist").open("r") as f:
                s = f.read().strip()
            for part in s.split(","):
                if "-" in part:
                    lo, hi = part.split("-")
                    for cpu in range(int(lo), int(hi) + 1):
                        mapping[cpu] = i
                else:
                    cpu = int(part)
                    mapping[cpu] = i

    return mapping


@lru_cache(maxsize=1)
def get_numa_node_cpu_mapping() -> dict[int, list[int]]:
    """
    Map NUMA nodes to CPU cores.
    The key corresponds to the NUMA node number,
    and the value is the list of CPU cores that belong to that NUMA node.

    Returns:
        A dictionary mapping NUMA nodes to lists of CPU cores.

    """
    cpu_numa_mapping = get_cpu_numa_node_mapping()

    numa_cpu_mapping: dict[int, list[int]] = {}
    for cpu_idx, numa_node in enumerate(cpu_numa_mapping):
        if numa_node is not None:
            if numa_node not in numa_cpu_mapping:
                numa_cpu_mapping[numa_node] = []
            numa_cpu_mapping[numa_node].append(cpu_idx)
    return numa_cpu_mapping


@lru_cache
def get_numa_node_by_bdf(bdf: str) -> str:
    """
    Get the NUMA node for a given PCI device BDF (Bus:Device.Function) address.

    Args:
        bdf:
            The PCI device BDF address (e.g., "0000:00:1f.0").

    Returns:
        The NUMA node index if found, otherwise blank string.

    """
    if bdf:
        with contextlib.suppress(Exception):
            with Path(f"/sys/bus/pci/devices/{bdf}/numa_node").open("r") as f:
                s = f.read().strip()
            numa_node = int(s)
            if numa_node >= 0:
                return str(numa_node)

    return ""


@lru_cache
def map_cpu_affinity_to_numa_node(cpu_affinity: int | str | None) -> str:
    """
    Map CPU affinity to NUMA nodes.

    Args:
        cpu_affinity:
            The CPU affinity as an integer bitmask or a string (e.g., "0-3,5,7-9").

    Returns:
        A comma-separated string of NUMA node indices,
        or blank string if no NUMA nodes are found.

    """
    if cpu_affinity is None:
        return ""

    if isinstance(cpu_affinity, int):
        cpu_indices = bitmask_to_list(cpu_affinity)
    else:
        if not cpu_affinity:
            return ""
        cpu_indices: list[int] = str_range_to_list(cpu_affinity)

    cpu_numa_mapping = get_cpu_numa_node_mapping()

    numa_nodes: set[int] = set()
    for cpu_idx in cpu_indices:
        if 0 <= cpu_idx < len(cpu_numa_mapping):
            numa_node = cpu_numa_mapping[cpu_idx]
            if numa_node is not None:
                numa_nodes.add(numa_node)
    if not numa_nodes:
        return ""

    return list_to_str_range(sorted(numa_nodes))


@lru_cache
def map_numa_node_to_cpu_affinity(numa_node: int | str | None) -> str:
    """
    Map NUMA nodes to CPU affinity.

    Args:
        numa_node:
            The NUMA nodes as an integer bitmask or a string (e.g., "0-1,3").

    Returns:
        A comma-separated string of CPU core indices,
        or blank string if no CPU cores are found.

    """
    if numa_node is None:
        return ""

    if isinstance(numa_node, int):
        numa_indices = bitmask_to_list(numa_node)
    else:
        if not numa_node:
            return ""
        numa_indices: list[int] = str_range_to_list(numa_node)

    numa_cpu_mapping = get_numa_node_cpu_mapping()

    cpu_cores: set[int] = set()
    for numa_idx in numa_indices:
        if numa_idx in numa_cpu_mapping:
            cpu_cores.update(numa_cpu_mapping[numa_idx])
    if not cpu_cores:
        return ""

    return list_to_str_range(sorted(cpu_cores))


def bitmask_to_list(bitmask: int, offset: int = 0) -> list[int]:
    """
    Convert a bitmask to a list of set bit indices.

    Args:
        bitmask:
            The bitmask as an integer.
        offset:
            The offset to add to each index.

    Returns:
        A list of indices where the bits are set to 1.

    """
    bits_len = bitmask.bit_length()
    indices = [offset + i for i in range(bits_len) if (bitmask >> i) & 1]
    return indices


def list_to_str_range(indices: list[int]) -> str:
    """
    Convert a list of indices to a comma-separated string with ranges.

    Args:
        indices:
            The list of indices, must be sorted in ascending order.

    Returns:
        A comma-separated string with ranges (e.g., "0,2-4,6").

    """
    if not indices:
        return ""

    if len(indices) == 1:
        return f"{indices[0]}"
    if len(indices) == (indices[-1] - indices[0] + 1):
        return f"{indices[0]}-{indices[-1]}"

    start, end = indices[0], indices[0]
    ranges: list[tuple[int, int]] = []
    for i in indices[1:]:
        if i == end + 1:
            end = i
        else:
            ranges.append((start, end))
            start, end = i, i
    ranges.append((start, end))

    str_range_parts: list[str] = []
    for start, end in ranges:
        if start == end:
            str_range_parts.append(f"{start}")
        else:
            str_range_parts.append(f"{start}-{end}")
    str_range = ",".join(str_range_parts)

    return str_range


def str_range_to_list(str_range: str) -> list[int]:
    """
    Convert a comma-separated string with ranges to a list of indices.

    Args:
        str_range:
            A comma-separated string with ranges (e.g., "0,2-4,6").

    Returns:
        A list of indices.

    """
    if not str_range:
        return []

    str_range_parts = str_range.split(",")

    indices: set[int] = set()
    for _part in str_range_parts:
        part = _part.strip()
        if "-" in part:
            lo, hi = part.split("-")
            lo_idx = safe_int(lo, -1)
            hi_idx = safe_int(hi, -1)
            if lo_idx == -1 or hi_idx == -1 or lo_idx > hi_idx:
                continue
            indices.update(range(lo_idx, hi_idx + 1))
        else:
            idx = safe_int(part, -1)
            if idx == -1:
                continue
            indices.add(idx)

    return sorted(indices)


def bitmask_to_str(bitmask_list: list) -> str:
    """
    Convert a bitmask to a comma-separated string of set bit indices.

    Args:
        bitmask_list:
            An integer list stores each item in bitmask.

    Returns:
        If a bitmask are contiguous, returns a range string (e.g., "2-5"),
        Otherwise, returns a comma-separated string of indices (e.g., "0,2-4").

    """
    bits_lists = []
    offset = 0
    for bitmask in bitmask_list:
        if bitmask != 0:
            bits_lists.extend(bitmask_to_list(bitmask, offset))
        offset += get_bits_size()

    return list_to_str_range(sorted(bits_lists))


_PCI_IDS_PATHS: tuple[str, ...] = (
    "/usr/share/hwdata/pci.ids",
    "/usr/share/pci.ids",
    "/usr/share/misc/pci.ids",
)
"""
Candidate locations of the PCI ID database,
in the order the operator's GetPCIDeviceNames probes them.
"""


def _normalize_pci_id(value: int | str | None) -> str:
    """
    Normalize a PCI ID to the lowercase hexadecimal form the PCI ID database uses.

    Args:
        value:
            The PCI ID, e.g. 0x1002, "0x1002" or "1002".
            sysfs reports it prefixed, the vendor SMI libraries report an integer.

    Returns:
        The normalized PCI ID, or an empty string if there is none.

    """
    if value is None:
        return ""
    if isinstance(value, int):
        return f"{value:04x}"
    return value.strip().lower().removeprefix("0x")


@lru_cache
def _load_pci_device_names(
    vendor: str,
) -> dict[str, tuple[str, dict[tuple[str, str], str]]]:
    """
    Parse the PCI ID database for one vendor.

    Mirrors the parsing of the operator's GetPCIDeviceNames: a vendor line
    starts at column 0, a device line behind one tab, a subsystem line behind
    two. The database also holds a device class table ("C 03  Display
    controller") and comments, which are read as vendor lines and never match
    a real vendor, so they gate off the same way an unrequested vendor does.

    Args:
        vendor:
            The normalized PCI vendor ID to parse for.

    Returns:
        A mapping of PCI device ID to the device's name and its subsystem
        names, keyed by (subsystem vendor ID, subsystem device ID).
        Empty if the database or the vendor is not found.

    """
    names: dict[str, tuple[str, dict[tuple[str, str], str]]] = {}
    if not vendor:
        return names

    path = next((p for p in map(Path, _PCI_IDS_PATHS) if p.exists()), None)
    if not path:
        return names

    in_vendor = False
    device = ""
    with (
        contextlib.suppress(OSError),
        path.open("r", encoding="utf-8", errors="ignore") as f,
    ):
        for raw_line in f:
            line = raw_line.rstrip("\n")
            if not line:
                continue

            fields = line.split()

            # A vendor line, which switches the section being parsed. A line
            # holding a single field leaves the section as it is, as the
            # operator does.
            if not line.startswith("\t"):
                if len(fields) > 1:
                    in_vendor = fields[0].lower() == vendor
                    device = ""
                continue

            if not in_vendor:
                continue

            # A device line.
            if not line.startswith("\t\t"):
                if len(fields) > 1:
                    device = fields[0].lower()
                    names[device] = (" ".join(fields[1:]), {})
                continue

            # A subsystem line, belonging to the device line above it.
            if device and len(fields) > 2:
                names[device][1][(fields[0].lower(), fields[1].lower())] = " ".join(
                    fields[2:],
                )

    return names


def get_pci_device_name(
    vendor: int | str,
    device: int | str,
    subvendor: int | str = "",
    subdevice: int | str = "",
) -> str:
    """
    Get the name of a PCI device from the local PCI ID database.

    Mirrors the operator's GetPCIDeviceNames/GetName, which prefers the
    subsystem name over the device name: a board vendor's name for the card is
    more precise than the chip's.

    Args:
        vendor:
            The PCI vendor ID, e.g. 0x1002, "0x1002" or "1002".
        device:
            The PCI device ID.
        subvendor:
            The PCI subsystem vendor ID, if any.
        subdevice:
            The PCI subsystem device ID, if any.

    Returns:
        The name of the device,
        or an empty string if the database or the device is not found.

    """
    vendor = _normalize_pci_id(vendor)
    device = _normalize_pci_id(device)
    if not vendor or not device:
        return ""

    entry = _load_pci_device_names(vendor).get(device)
    if not entry:
        return ""

    name, subnames = entry
    subvendor = _normalize_pci_id(subvendor)
    subdevice = _normalize_pci_id(subdevice)
    if subvendor and subdevice:
        return subnames.get((subvendor, subdevice), name)
    return name
