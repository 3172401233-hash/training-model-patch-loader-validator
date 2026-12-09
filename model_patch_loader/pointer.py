"""Atomic current-pointer publication and rollback."""

from __future__ import annotations

import fcntl
import os
import secrets
import time
from pathlib import Path

from .errors import PointerError
from .manifest import BundleManifest, CurrentPointer
from .store import ArtifactStore
from .util import atomic_write_json


class CurrentPointerStore:
    """Owns ``models/<model>/current.json`` and its publication lock."""

    def __init__(self, root: str | os.PathLike[str], model: str):
        self.root = Path(root)
        self.model = model
        self.model_dir = self.root / "models" / model
        self.pointer_path = self.model_dir / "current.json"
        self.lock_path = self.model_dir / "publish.lock"
        self.model_dir.mkdir(parents=True, exist_ok=True)

    def read(self) -> CurrentPointer | None:
        if not self.pointer_path.exists():
            return None
        try:
            import json

            value = json.loads(self.pointer_path.read_text(encoding="utf-8"))
            return CurrentPointer.from_dict(value)
        except (OSError, ValueError) as exc:
            raise PointerError(f"cannot read current pointer {self.pointer_path}: {exc}") from exc

    def require(self) -> CurrentPointer:
        pointer = self.read()
        if pointer is None:
            raise PointerError(f"current pointer does not exist: {self.pointer_path}")
        return pointer

    def write(self, pointer: CurrentPointer) -> None:
        if pointer.model != self.model:
            raise PointerError(
                f"pointer model {pointer.model!r} does not match store model {self.model!r}"
            )
        atomic_write_json(self.pointer_path, pointer.to_dict())

    def lock(self):
        handle = open(self.lock_path, "a+b")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        except BaseException:
            handle.close()
            raise
        return _FileLock(handle)

    def publish_manifest(
        self,
        store: ArtifactStore,
        manifest: BundleManifest,
        *,
        change_kind: str = "publish",
        change_id: str | None = None,
        publisher: str = "model-patch-loader",
    ) -> CurrentPointer:
        """Publish a fully written and verified immutable manifest atomically."""
        with self.lock():
            manifest_path, manifest_digest = store.write_manifest(manifest)
            relative_manifest = os.path.relpath(manifest_path, self.root)
            pointer = CurrentPointer(
                model=self.model,
                version=manifest.version,
                generation_id=manifest.generation_id,
                manifest_path=relative_manifest,
                manifest_digest=manifest_digest,
                bundle_fingerprint=manifest.fingerprint(),
                shard_set_fingerprint=manifest.shard_set_fingerprint(),
                published_at_ns=time.time_ns(),
                change_id=change_id or f"{change_kind}-{secrets.token_hex(8)}",
                change_kind=change_kind,
                publisher=publisher,
            )
            self.write(pointer)
            return pointer

    def rollback_to(self, pointer: CurrentPointer, *, reason: str = "rollback") -> CurrentPointer:
        """Atomically move the current pointer back to an existing complete bundle."""
        with self.lock():
            rolled_back = CurrentPointer(
                model=pointer.model,
                version=pointer.version,
                generation_id=pointer.generation_id,
                manifest_path=pointer.manifest_path,
                manifest_digest=pointer.manifest_digest,
                bundle_fingerprint=pointer.bundle_fingerprint,
                shard_set_fingerprint=pointer.shard_set_fingerprint,
                published_at_ns=time.time_ns(),
                change_id=f"rollback-{secrets.token_hex(8)}",
                change_kind="rollback",
                publisher=f"rollback:{reason}"[:120],
            )
            self.write(rolled_back)
            return rolled_back


class _FileLock:
    def __init__(self, handle):
        self._handle = handle

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        finally:
            self._handle.close()
        return False
