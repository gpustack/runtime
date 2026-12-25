from __future__ import annotations as __future_annotations__

import errno
import logging
import os
import posixpath
import stat
from pathlib import Path
from typing import Self

from .. import envs

logger = logging.getLogger(__name__)

DEFAULT_HOST_ROOT = "/host"
"""
Default container mount path where the host root filesystem is mounted read-only.
"""

_MAX_SYMLINK_HOPS = 40
"""
Maximum number of symbolic link expansions allowed per host-path resolution.
"""

_HOST_ROOT_MARKERS = ("etc", "proc", "usr")
"""
Top-level directories required inside a valid Linux host root filesystem.
"""

_READ_CHUNK_SIZE = 65536

_INFINIBAND_DEV_PATH = "/dev/infiniband"
"""
Default host path where InfiniBand RDMA device nodes reside.
"""


def normalize_mount_path(path: str | None) -> str:
    """
    Normalize a POSIX container mount target path for equality comparisons.

    Args:
        path:
            The mount path to normalize.

    Returns:
        The normalized POSIX path, or an empty string if path is empty.

    """
    if not path:
        return ""
    normalized = posixpath.normpath(path)
    if normalized.startswith("//"):
        normalized = "/" + normalized.lstrip("/")
    return normalized


def mount_paths_overlap(a: str | None, b: str | None) -> bool:
    """
    Report whether two POSIX container mount target paths overlap.

    Two paths overlap when they normalize to the same path or one is an
    ancestor of the other by path components.

    Args:
        a:
            The first mount path to compare.
        b:
            The second mount path to compare.

    Returns:
        True if the two paths overlap, False otherwise.

    """
    norm_a = normalize_mount_path(a)
    norm_b = normalize_mount_path(b)
    if not norm_a or not norm_b:
        return False
    if norm_a == norm_b:
        return True
    # Keep relative paths from falsely overlapping "/" or absolute paths.
    if norm_a.startswith("/") != norm_b.startswith("/"):
        return False
    if norm_a == "/" or norm_b == "/":
        return True
    return norm_a.startswith(f"{norm_b}/") or norm_b.startswith(f"{norm_a}/")


def is_host_root_mount_path(
    path: str | None,
    host_root: str | None = None,
) -> bool:
    """
    Report whether a container mount destination matches the configured host root.

    Args:
        path:
            The container mount destination to check.
        host_root:
            Optional host-root mount path override. Defaults to
            ``envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT``.

    Returns:
        True if the destination matches the configured host root.

    """
    if host_root is None:
        host_root = envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT
    normalized_host_root = normalize_mount_path(host_root)
    if not normalized_host_root or normalized_host_root == "/":
        return False
    return normalize_mount_path(path) == normalized_host_root


def normalize_host_path(host_path: str) -> list[str]:
    """
    Validate and split a native host path without folding ``..`` segments.

    Args:
        host_path:
            The native host path (e.g., ``/etc/hccl_rootinfo.json``).

    Returns:
        A list of clean path segments, or an empty list for ``/``.

    Raises:
        ValueError:
            If host_path is empty, contains a NUL byte, or contains a ``..`` segment.

    """
    if not host_path:
        msg = "Host path must not be empty"
        raise ValueError(msg)
    if "\x00" in host_path:
        msg = f"Host path {host_path!r} contains NUL byte"
        raise ValueError(msg)

    clean_parts: list[str] = []
    for part in host_path.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            msg = f"Host path {host_path!r} must not contain '..' segment"
            raise ValueError(msg)
        clean_parts.append(part)
    return clean_parts


class ReadOnlyHostFS:
    """
    Strictly read-only inspector for a host root filesystem mounted at a prefix.

    Callers pass native host paths (such as ``/etc/hccl_rootinfo.json`` or
    ``/lib/route.conf``) without prepending the mount prefix. Every lookup is
    confined inside the opened root directory descriptor, resolving intermediate
    relative and absolute symbolic links within that root boundary.
    """

    def __init__(self, root_fd: int, root_path: str):
        self._root_fd: int | None = root_fd
        self._root_path = root_path

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def close(self) -> None:
        """
        Release the underlying host root directory descriptor.
        """
        if self._root_fd is not None:
            fd = self._root_fd
            self._root_fd = None
            os.close(fd)

    def _require_root_fd(self) -> int:
        if self._root_fd is None:
            msg = f"Host root {self._root_path!r} is closed"
            raise ValueError(msg)
        return self._root_fd

    def _resolve_with_path(
        self,
        host_path: str,
        *,
        follow_leaf: bool,
    ) -> tuple[int, str | None, bool, list[str]]:
        """
        Walk host_path component-by-component inside the host root.

        Returns:
            A tuple ``(parent_fd, leaf_name, close_parent, resolved_parts)``.
            When ``close_parent`` is True, the caller must close ``parent_fd``.
            ``leaf_name`` is None when host_path resolves to a directory already
            opened as ``parent_fd``. ``resolved_parts`` lists the canonical
            directory components from the host root down to ``parent_fd``.

        """
        root_fd = self._require_root_fd()
        segments = normalize_host_path(host_path)
        if not segments:
            return root_fd, None, False, []

        stack: list[int] = [root_fd]
        resolved_parts: list[str] = []
        queue = list(segments)
        hops = 0

        try:
            while queue:
                seg = queue.pop(0)
                if seg in ("", "."):
                    continue
                if seg == "..":
                    if len(stack) == 1:
                        msg = f"Symlink target in {host_path!r} escapes host root"
                        raise PermissionError(msg)
                    os.close(stack.pop())
                    resolved_parts.pop()
                    continue

                is_leaf = len(queue) == 0
                if is_leaf and not follow_leaf:
                    close_parent = len(stack) > 1
                    parent_fd = stack.pop() if close_parent else root_fd
                    return parent_fd, seg, close_parent, resolved_parts

                cur_fd = stack[-1]
                st = os.lstat(seg, dir_fd=cur_fd)

                if stat.S_ISLNK(st.st_mode):
                    hops += 1
                    if hops > _MAX_SYMLINK_HOPS:
                        raise OSError(
                            errno.ELOOP,
                            f"Exceeded {_MAX_SYMLINK_HOPS} symlink hops while resolving {host_path!r}",
                        )
                    target = os.readlink(seg, dir_fd=cur_fd)
                    if not target or "\x00" in target:
                        msg = f"Invalid symlink target {target!r} while resolving {host_path!r}"
                        raise ValueError(msg)
                    if target.startswith("/"):
                        while len(stack) > 1:
                            os.close(stack.pop())
                        resolved_parts.clear()
                    target_parts = [p for p in target.split("/") if p not in ("", ".")]
                    queue = target_parts + queue
                    continue

                if is_leaf:
                    close_parent = len(stack) > 1
                    parent_fd = stack.pop() if close_parent else root_fd
                    return parent_fd, seg, close_parent, resolved_parts

                if not stat.S_ISDIR(st.st_mode):
                    raise NotADirectoryError(
                        errno.ENOTDIR,
                        "Not a directory",
                        host_path,
                    )

                next_fd = os.open(
                    seg,
                    os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                    dir_fd=cur_fd,
                )
                stack.append(next_fd)
                resolved_parts.append(seg)

            close_parent = len(stack) > 1
            parent_fd = stack.pop() if close_parent else root_fd
            return parent_fd, None, close_parent, resolved_parts
        finally:
            for fd in reversed(stack[1:]):
                os.close(fd)

    def _resolve_with_depth(
        self,
        host_path: str,
        *,
        follow_leaf: bool,
    ) -> tuple[int, str | None, bool, int]:
        """
        Walk host_path component-by-component inside the host root.

        Returns:
            A tuple ``(parent_fd, leaf_name, close_parent, parent_depth)``.
            When ``close_parent`` is True, the caller must close ``parent_fd``.
            ``leaf_name`` is None when host_path resolves to the root itself.
            ``parent_depth`` is the number of directory levels below host root.

        """
        parent_fd, leaf_name, close_parent, resolved_parts = self._resolve_with_path(
            host_path,
            follow_leaf=follow_leaf,
        )
        return parent_fd, leaf_name, close_parent, len(resolved_parts)

    def _resolve(
        self,
        host_path: str,
        *,
        follow_leaf: bool,
    ) -> tuple[int, str | None, bool]:
        """
        Walk host_path component-by-component inside the host root.

        Returns:
            A tuple ``(parent_fd, leaf_name, close_parent)``. When
            ``close_parent`` is True, the caller must close ``parent_fd``.
            ``leaf_name`` is None when host_path resolves to the root itself.

        """
        parent_fd, leaf_name, close_parent, _ = self._resolve_with_depth(
            host_path,
            follow_leaf=follow_leaf,
        )
        return parent_fd, leaf_name, close_parent

    @staticmethod
    def _validate_symlink_target_confined(
        target: str,
        parent_depth: int,
        host_path: str,
    ) -> None:
        if not target or "\x00" in target:
            msg = f"Invalid symlink target {target!r} for {host_path!r}"
            raise ValueError(msg)

        cur_depth = 0 if target.startswith("/") else parent_depth
        for part in target.split("/"):
            if part in ("", "."):
                continue
            if part == "..":
                cur_depth -= 1
                if cur_depth < 0:
                    msg = (
                        f"Symlink target {target!r} of {host_path!r} escapes host root"
                    )
                    raise PermissionError(msg)
            else:
                cur_depth += 1

    def listdir(self, host_path: str) -> list[str]:
        """
        List directory entries at host_path inside the host root.

        Intermediate and leaf symbolic links are resolved strictly inside the
        host root before opening the target directory with ``O_DIRECTORY | O_NOFOLLOW``.

        Args:
            host_path:
                The native host directory path.

        Returns:
            A sorted list of entry names inside the directory.

        Raises:
            OSError:
                If the path does not exist, is not a directory, or hits a symlink loop.
            PermissionError:
                If any symlink traversed escapes the host root.
            ValueError:
                If host_path is invalid or the host root is closed.

        """
        parent_fd, leaf_name, close_parent = self._resolve(host_path, follow_leaf=True)
        try:
            if leaf_name is None:
                return sorted(os.listdir(parent_fd))  # noqa: PTH208

            dir_fd = os.open(
                leaf_name,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                dir_fd=parent_fd,
            )
            try:
                return sorted(os.listdir(dir_fd))  # noqa: PTH208
            finally:
                os.close(dir_fd)
        finally:
            if close_parent:
                os.close(parent_fd)

    def readlink(self, host_path: str) -> str | None:
        """
        Read the target of a symbolic link at host_path inside the host root.

        Intermediate directory symlinks are resolved inside the host root, while
        the leaf component itself is inspected without following it. Returns
        ``None`` when the path does not exist or is not a symbolic link. Raises
        ``PermissionError`` when either an intermediate symlink or the readlink
        target itself escapes the host root.

        Args:
            host_path:
                The native host path to inspect.

        Returns:
            The symbolic link target string, or None if missing or not a symlink.

        Raises:
            PermissionError:
                If any traversed symlink or the leaf symlink target escapes the host root.
            OSError:
                If symlink resolution exceeds the hop limit.
            ValueError:
                If host_path is invalid, the symlink target is invalid, or the host root is closed.

        """
        try:
            parent_fd, leaf_name, close_parent, parent_depth = self._resolve_with_depth(
                host_path,
                follow_leaf=False,
            )
        except (FileNotFoundError, NotADirectoryError):
            return None

        try:
            if leaf_name is None:
                return None

            try:
                st = os.lstat(leaf_name, dir_fd=parent_fd)
            except (FileNotFoundError, NotADirectoryError):
                return None

            if not stat.S_ISLNK(st.st_mode):
                return None

            try:
                target = os.readlink(leaf_name, dir_fd=parent_fd)
            except OSError as e:
                if e.errno in (errno.ENOENT, errno.EINVAL, errno.ENOTDIR):
                    return None
                raise

            self._validate_symlink_target_confined(target, parent_depth, host_path)
            return target
        finally:
            if close_parent:
                os.close(parent_fd)

    def realpath(self, host_path: str) -> str:
        """
        Resolve all symbolic links in host_path strictly inside the host root
        and return the canonical host-relative POSIX path.

        Args:
            host_path:
                The native host path to resolve.

        Returns:
            The canonical host-relative POSIX path (starting with ``/``).

        Raises:
            OSError:
                If the path does not exist or symlink resolution exceeds the hop limit.
            PermissionError:
                If any symlink traversed escapes the host root.
            ValueError:
                If host_path is invalid, a symlink target is invalid, or the host root is closed.

        """
        parent_fd, leaf_name, close_parent, resolved_parts = self._resolve_with_path(
            host_path,
            follow_leaf=True,
        )
        try:
            parts = (
                [*resolved_parts, leaf_name]
                if leaf_name is not None
                else resolved_parts
            )
            return "/" + "/".join(parts)
        finally:
            if close_parent:
                os.close(parent_fd)

    def stat(self, host_path: str) -> os.stat_result:
        """
        Stat host_path inside the host root, following symlinks inside the root.
        """
        parent_fd, leaf_name, close_parent = self._resolve(host_path, follow_leaf=True)
        try:
            if leaf_name is None:
                return os.fstat(parent_fd)
            return os.lstat(leaf_name, dir_fd=parent_fd)
        finally:
            if close_parent:
                os.close(parent_fd)

    def lstat(self, host_path: str) -> os.stat_result:
        """
        Lstat host_path inside the host root without following the leaf component.

        Intermediate directory symlinks (such as merged-usr ``/lib -> /usr/lib``)
        are resolved inside the host root.
        """
        parent_fd, leaf_name, close_parent = self._resolve(host_path, follow_leaf=False)
        try:
            if leaf_name is None:
                return os.fstat(parent_fd)
            return os.lstat(leaf_name, dir_fd=parent_fd)
        finally:
            if close_parent:
                os.close(parent_fd)

    def read_regular_file(self, host_path: str, max_bytes: int) -> bytes:
        """
        Read up to max_bytes from a regular non-symlink file at host_path.

        Intermediate directory symlinks are resolved inside the host root, while
        a symbolic link, directory, FIFO, device, or file exceeding max_bytes at
        the leaf is rejected.

        Args:
            host_path:
                The native host file path.
            max_bytes:
                Maximum allowed file size in bytes.

        Returns:
            The raw bytes of the file.

        Raises:
            OSError:
                If the path cannot be inspected, is not a regular file, changes
                identity while opening, or cannot be read.
            ValueError:
                If max_bytes is non-positive, the path is invalid, or the file
                exceeds max_bytes.

        """
        if max_bytes <= 0:
            msg = f"max_bytes must be positive, got {max_bytes}"
            raise ValueError(msg)

        parent_fd, leaf_name, close_parent = self._resolve(host_path, follow_leaf=False)
        try:
            if leaf_name is None:
                msg = f"{host_path!r} is not a regular file"
                raise IsADirectoryError(errno.EISDIR, msg, host_path)

            lstat_info = os.lstat(leaf_name, dir_fd=parent_fd)
            if not stat.S_ISREG(lstat_info.st_mode):
                msg = f"{host_path!r} is not a regular file"
                raise OSError(errno.EINVAL, msg, host_path)
            if lstat_info.st_size > max_bytes:
                msg = (
                    f"{host_path!r} size {lstat_info.st_size} exceeds limit {max_bytes}"
                )
                raise ValueError(msg)

            open_flags = os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0)
            file_fd = os.open(leaf_name, open_flags, dir_fd=parent_fd)
            try:
                fstat_info = os.fstat(file_fd)
                if not stat.S_ISREG(fstat_info.st_mode):
                    msg = f"Opened {host_path!r} is not a regular file"
                    raise OSError(errno.EINVAL, msg, host_path)
                if not os.path.samestat(lstat_info, fstat_info):
                    msg = f"File identity changed while opening {host_path!r}"
                    raise OSError(errno.EIO, msg, host_path)
                if fstat_info.st_size > max_bytes:
                    msg = f"{host_path!r} size {fstat_info.st_size} exceeds limit {max_bytes}"
                    raise ValueError(msg)

                chunks: list[bytes] = []
                total = 0
                limit = max_bytes + 1
                while total < limit:
                    chunk = os.read(file_fd, min(_READ_CHUNK_SIZE, limit - total))
                    if not chunk:
                        break
                    chunks.append(chunk)
                    total += len(chunk)

                if total > max_bytes:
                    msg = f"{host_path!r} grew beyond limit {max_bytes} during read"
                    raise ValueError(msg)

                return b"".join(chunks)
            finally:
                os.close(file_fd)
        finally:
            if close_parent:
                os.close(parent_fd)


def _validate_host_root_markers(hfs: ReadOnlyHostFS, root_path: str) -> None:
    for marker in _HOST_ROOT_MARKERS:
        st = hfs.stat(f"/{marker}")
        if not stat.S_ISDIR(st.st_mode):
            msg = f"Host root {root_path!r} marker {marker!r} is not a directory"
            raise NotADirectoryError(errno.ENOTDIR, msg, marker)


def open_host_root(root_path: str | None = None) -> ReadOnlyHostFS:
    """
    Open a host root filesystem and verify that ``etc``, ``proc``, and ``usr``
    exist inside it as directories.

    Args:
        root_path:
            The container path where the host root is mounted. Defaults to
            ``envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT``.

    Returns:
        An open ReadOnlyHostFS instance.

    Raises:
        ValueError:
            If root_path is empty or a required marker is not a directory.
        OSError:
            If root_path or a required marker cannot be opened or stated.

    """
    if root_path is None:
        root_path = envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT
    if not root_path:
        msg = "Host root path must not be empty"
        raise ValueError(msg)

    root_fd = os.open(root_path, os.O_RDONLY | os.O_DIRECTORY)
    hfs = ReadOnlyHostFS(root_fd, root_path)
    try:
        _validate_host_root_markers(hfs, root_path)
    except Exception:
        hfs.close()
        raise

    return hfs


def has_host_infiniband_devices(
    dev_path: str = _INFINIBAND_DEV_PATH,
    *,
    host_root: str | None = None,
) -> bool:
    """
    Report whether host InfiniBand device nodes exist.

    When a host root filesystem is mounted (such as ``/host`` inside a
    containerized worker), inspect ``dev_path`` inside that host root first.
    Otherwise fall back to inspecting ``dev_path`` directly on the local host.

    Args:
        dev_path:
            The native host device path to inspect. Defaults to ``/dev/infiniband``.
        host_root:
            Optional host-root mount path override. Defaults to
            ``envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT``.

    Returns:
        True if ``dev_path`` exists as a directory or character device.

    """
    if not dev_path:
        return False

    effective_host_root = (
        envs.GPUSTACK_RUNTIME_DEPLOY_HOST_ROOT if host_root is None else host_root
    )
    normalized_host_root = normalize_mount_path(effective_host_root)
    if normalized_host_root and normalized_host_root != "/":
        try:
            with open_host_root(normalized_host_root) as hfs:
                try:
                    st = hfs.stat(dev_path)
                except (OSError, ValueError):
                    # Host root opened cleanly, so an absent device path is authoritative.
                    return False
                return bool(stat.S_ISDIR(st.st_mode) or stat.S_ISCHR(st.st_mode))
        except (OSError, ValueError) as e:
            logger.debug(
                "Host root %r unavailable (%s), falling back to local path %r",
                normalized_host_root,
                e,
                dev_path,
            )

    try:
        st = Path(dev_path).stat()
    except OSError:
        return False
    return bool(stat.S_ISDIR(st.st_mode) or stat.S_ISCHR(st.st_mode))
