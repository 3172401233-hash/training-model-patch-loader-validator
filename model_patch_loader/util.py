"""Small filesystem, hashing and process-metrics helpers."""

from __future__ import annotations

import hashlib
import json
import os
import resource
import secrets
import tempfile
from pathlib import Path
from typing import Any, Iterable


CHUNK_SIZE = 1024 * 1024


def canonical_json(value: Any) -> bytes:
    """Return the deterministic JSON encoding used for fingerprints."""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | os.PathLike[str], chunk_size: int = CHUNK_SIZE) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def fsync_directory(path: str | os.PathLike[str]) -> None:
    """Best-effort directory fsync so a rename is durable."""
    try:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        descriptor = os.open(path, flags)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        # Some filesystems do not support fsync on directories.
        pass
    finally:
        os.close(descriptor)


def atomic_write_bytes(path: str | os.PathLike[str], data: bytes, fsync: bool = True) -> None:
    """Write ``data`` to a temp file, fsync it, and atomically rename it."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.tmp.",
        suffix=f".{secrets.token_hex(6)}",
        dir=str(target.parent),
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            if fsync:
                os.fsync(handle.fileno())
        os.replace(temporary, target)
        if fsync:
            fsync_directory(target.parent)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise


def atomic_write_json(path: str | os.PathLike[str], value: Any) -> None:
    atomic_write_bytes(path, canonical_json(value) + b"\n")


def read_json(path: str | os.PathLike[str]) -> Any:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def current_rss_bytes() -> int:
    """Return current resident set size from Linux ``/proc`` when available."""
    try:
        for line in Path("/proc/self/status").read_text(encoding="ascii").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return 0


def peak_rss_bytes() -> int:
    """Return peak RSS in bytes (``ru_maxrss`` is KiB on Linux)."""
    try:
        return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024
    except (AttributeError, ValueError):
        return current_rss_bytes()


def mapped_file_paths() -> set[str]:
    """Return all file paths currently mapped by this process."""
    paths: set[str] = set()
    try:
        lines = Path("/proc/self/maps").read_text(encoding="ascii").splitlines()
    except OSError:
        return paths
    for line in lines:
        if "/" not in line:
            continue
        parts = line.split(None, 5)
        if len(parts) == 6:
            path = parts[5].strip()
            if path and not path.startswith("["):
                paths.add(path)
    return paths


def file_inode(path: str | os.PathLike[str]) -> int:
    return os.stat(path).st_ino


def unique_sorted(values: Iterable[str]) -> list[str]:
    return sorted(set(values))
