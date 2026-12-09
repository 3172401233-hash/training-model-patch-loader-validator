"""Content-addressed artifact and immutable manifest storage."""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from typing import Any

from .errors import ArtifactError, ManifestError
from .manifest import BundleManifest, ShardArtifact
from .util import (
    atomic_write_bytes,
    atomic_write_json,
    fsync_directory,
    sha256_file,
    sha256_bytes,
)


class ArtifactStore:
    """Stores immutable shard bytes and manifests under one root.

    Shard objects are addressed by their SHA-256 digest.  A replaced patch
    therefore gets a new inode/path and can coexist with the old mapping until
    every reader releases it.
    """

    def __init__(self, root: str | os.PathLike[str]):
        self.root = Path(root)
        self.objects_dir = self.root / "store" / "objects"
        self.manifests_dir = self.root / "store" / "manifests"
        self.quarantine_dir = self.root / "store" / "quarantine"
        self.objects_dir.mkdir(parents=True, exist_ok=True)
        self.manifests_dir.mkdir(parents=True, exist_ok=True)
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)

    def object_relative_path(self, digest: str) -> str:
        self._validate_digest(digest)
        return f"store/objects/{digest[:2]}/{digest}"

    def object_path(self, digest: str) -> Path:
        return self.root / self.object_relative_path(digest)

    @staticmethod
    def _validate_digest(digest: str) -> None:
        if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            raise ArtifactError(f"invalid sha256 digest: {digest!r}")

    def has_object(self, digest: str) -> bool:
        return self.object_path(digest).is_file()

    def write_object_bytes(self, data: bytes, digest: str | None = None) -> ShardArtifact:
        actual_digest = sha256_bytes(data)
        if digest is not None and digest != actual_digest:
            raise ArtifactError("bytes digest does not match requested digest")
        path = self.object_path(actual_digest)
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_bytes(path, data)
            fsync_directory(path.parent)
        return ShardArtifact(
            shard_id="",
            digest=actual_digest,
            size=len(data),
            object_path=self.object_relative_path(actual_digest),
        )

    def import_file(self, source: str | os.PathLike[str], shard_id: str = "", role: str = "base",
                     generation_id: str = "", patch_id: str = "") -> ShardArtifact:
        source_path = Path(source)
        if not source_path.is_file():
            raise ArtifactError(f"source shard does not exist: {source_path}")
        size = source_path.stat().st_size
        digest = sha256_file(source_path)
        destination = self.object_path(digest)
        if not destination.exists():
            destination.parent.mkdir(parents=True, exist_ok=True)
            linked = False
            try:
                os.link(source_path, destination)
                linked = True
            except OSError:
                linked = False
            if not linked:
                temporary = destination.with_name(f".import.{os.getpid()}.{digest[:12]}.tmp")
                try:
                    with open(source_path, "rb") as src, open(temporary, "wb") as dst:
                        shutil.copyfileobj(src, dst, length=1024 * 1024)
                    with open(temporary, "rb+") as handle:
                        handle.flush()
                        os.fsync(handle.fileno())
                    os.replace(temporary, destination)
                    fsync_directory(destination.parent)
                except BaseException:
                    try:
                        temporary.unlink()
                    except FileNotFoundError:
                        pass
                    raise
            else:
                fsync_directory(destination.parent)
        actual_size = destination.stat().st_size
        if actual_size != size:
            raise ArtifactError(f"imported object size changed for {digest[:12]}")
        return ShardArtifact(
            shard_id=shard_id,
            digest=digest,
            size=actual_size,
            object_path=self.object_relative_path(digest),
            role=role,
            generation_id=generation_id,
            patch_id=patch_id,
        )

    def verify_object(self, digest: str, expected_size: int, full_hash: bool = True) -> None:
        path = self.object_path(digest)
        if not path.is_file():
            raise ArtifactError(f"missing artifact object: {digest[:12]} ({path})")
        actual_size = path.stat().st_size
        if actual_size != expected_size:
            raise ArtifactError(
                f"size mismatch for {digest[:12]}: manifest={expected_size} file={actual_size}"
            )
        if full_hash:
            actual_digest = sha256_file(path)
            if actual_digest != digest:
                raise ArtifactError(
                    f"digest mismatch for {digest[:12]}: expected={digest} actual={actual_digest}"
                )

    def open_object(self, digest: str, mode: str = "rb"):
        self._validate_digest(digest)
        return open(self.object_path(digest), mode)

    def write_manifest(self, manifest: BundleManifest) -> tuple[Path, str]:
        path = self.manifests_dir / f"{manifest.generation_id}.json"
        payload = canonical_manifest_bytes(manifest)
        atomic_write_bytes(path, payload)
        digest = sha256_bytes(payload)
        return path, digest

    def manifest_path(self, generation_id: str) -> Path:
        if "/" in generation_id or ".." in generation_id:
            raise ManifestError(f"invalid generation id: {generation_id!r}")
        return self.manifests_dir / f"{generation_id}.json"

    def read_manifest_file(self, manifest_path: str | os.PathLike[str]) -> tuple[BundleManifest, bytes, str]:
        path = Path(manifest_path)
        if not path.is_absolute():
            path = self.root / path
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise ManifestError(f"manifest not readable: {path}: {exc}") from exc
        digest = sha256_bytes(raw)
        try:
            value = json_loads(raw)
            manifest = BundleManifest.from_dict(value)
        except ManifestError:
            raise
        except Exception as exc:
            raise ManifestError(f"invalid manifest JSON {path}: {exc}") from exc
        return manifest, raw, digest

    def read_manifest(self, manifest_reference: str) -> BundleManifest:
        manifest, _, _ = self.read_manifest_file(manifest_reference)
        return manifest

    def read_manifest_by_generation(self, generation_id: str) -> BundleManifest:
        return self.read_manifest(self.manifest_path(generation_id))

    def quarantine_manifest(self, generation_id: str) -> Path:
        source = self.manifest_path(generation_id)
        destination = self.quarantine_dir / f"{generation_id}.json"
        if source.exists():
            os.replace(source, destination)
            fsync_directory(self.quarantine_dir)
        return destination


def canonical_manifest_bytes(manifest: BundleManifest) -> bytes:
    from .util import canonical_json

    return canonical_json(manifest.to_dict()) + b"\n"


def json_loads(raw: bytes) -> dict[str, Any]:
    import json

    return json.loads(raw.decode("utf-8"))
