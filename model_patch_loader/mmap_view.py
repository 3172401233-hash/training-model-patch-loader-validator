"""Read-only real ``mmap`` wrapper for immutable shard files."""

from __future__ import annotations

import hashlib
import mmap
import os
from pathlib import Path
from typing import Optional

from .manifest import ShardArtifact


class MappedShard:
    """A read-only memory mapping plus its owning file descriptor."""

    def __init__(self, artifact: ShardArtifact, path: str | os.PathLike[str]):
        self.artifact = artifact
        self.path = Path(path)
        self._file = open(self.path, "rb")
        try:
            self.mapping = mmap.mmap(self._file.fileno(), 0, access=mmap.ACCESS_READ)
        except BaseException:
            self._file.close()
            raise
        self.closed = False

    @property
    def size(self) -> int:
        return self.artifact.size

    def read(self, offset: int, length: int) -> bytes:
        if self.closed:
            raise ValueError("mapped shard is closed")
        return bytes(self.mapping[offset : offset + length])

    def digest(self, chunk_size: int = 1024 * 1024) -> str:
        if self.closed:
            raise ValueError("mapped shard is closed")
        digest = hashlib.sha256()
        view = memoryview(self.mapping)
        try:
            for offset in range(0, len(view), chunk_size):
                digest.update(view[offset : min(offset + chunk_size, len(view))])
        finally:
            view.release()
        return digest.hexdigest()

    def first_bytes(self, length: int = 64) -> bytes:
        return self.read(0, min(length, self.size))

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self.mapping.close()
        finally:
            self._file.close()

    def __enter__(self) -> "MappedShard":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
