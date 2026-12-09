"""Strict all-or-nothing bundle loader and reference-counted mappings."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from .errors import BundleIncompleteError, ManifestError, PointerError
from .manifest import BundleManifest, CurrentPointer, ModelSpec, ShardArtifact
from .mmap_view import MappedShard
from .pointer import CurrentPointerStore
from .store import ArtifactStore
from .util import atomic_write_json, peak_rss_bytes


@dataclass
class LoadedBundle:
    """A verified complete bundle with all shard mappings open."""

    manifest: BundleManifest
    pointer: CurrentPointer | None
    mappings: dict[str, MappedShard]
    load_seconds: float
    peak_rss_bytes: int
    verified_mmap: bool
    node_id: str = ""

    @property
    def bundle_fingerprint(self) -> str:
        return self.manifest.fingerprint()

    @property
    def shard_set_fingerprint(self) -> str:
        return self.manifest.shard_set_fingerprint()

    def shard_digests(self) -> list[dict[str, Any]]:
        return [
            {
                "shard_id": shard.shard_id,
                "digest": shard.digest,
                "size": shard.size,
                "role": shard.role,
                "object_path": shard.object_path,
            }
            for shard in sorted(self.manifest.shards, key=lambda item: item.shard_id)
        ]

    def result_dict(self) -> dict[str, Any]:
        import os

        return {
            "ok": True,
            "pid": os.getpid(),
            "node_id": self.node_id,
            "model": self.manifest.model,
            "version": self.manifest.version,
            "generation_id": self.manifest.generation_id,
            "bundle_fingerprint": self.bundle_fingerprint,
            "shard_set_fingerprint": self.shard_set_fingerprint,
            "shard_count": len(self.manifest.shards),
            "total_bytes": self.manifest.total_bytes(),
            "shards": self.shard_digests(),
            "load_seconds": round(self.load_seconds, 6),
            "peak_rss_bytes": self.peak_rss_bytes,
            "verified_mmap": self.verified_mmap,
            "complete": True,
            "mixed": False,
        }

    def close(self) -> None:
        for mapping in self.mappings.values():
            mapping.close()
        self.mappings.clear()

    def __enter__(self) -> "LoadedBundle":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class StrictModelLoader:
    """Loads only pointer sets whose manifest and every shard verify."""

    def __init__(
        self,
        root: str | Path,
        model: str = "training-model",
        *,
        verify_hashes: bool = True,
        scan_mappings: bool = True,
        expected_shard_ids: Iterable[str] | None = None,
    ):
        self.root = Path(root)
        self.model = model
        self.verify_hashes = verify_hashes
        self.scan_mappings = scan_mappings
        self.store = ArtifactStore(self.root)
        self.pointers = CurrentPointerStore(self.root, model)
        self.spec = self._load_spec()
        if expected_shard_ids is not None:
            self.expected_shard_ids = sorted(expected_shard_ids)
        elif self.spec is not None:
            self.expected_shard_ids = list(self.spec.shard_ids)
        else:
            self.expected_shard_ids = None

    def _load_spec(self) -> ModelSpec | None:
        path = self.pointers.model_dir / "spec.json"
        if not path.exists():
            return None
        try:
            import json

            return ModelSpec.from_dict(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError, ManifestError):
            return None

    def save_spec(self, spec: ModelSpec) -> None:
        atomic_write_json(self.pointers.model_dir / "spec.json", spec.to_dict())

    def validate_pointer(self, pointer: CurrentPointer) -> BundleManifest:
        if pointer.model != self.model:
            raise PointerError(
                f"pointer model {pointer.model!r} != loader model {self.model!r}"
            )
        manifest, raw_manifest, manifest_digest = self.store.read_manifest_file(
            pointer.manifest_path
        )
        if manifest.model != self.model:
            raise ManifestError("manifest model does not match pointer model")
        if manifest.generation_id != pointer.generation_id:
            raise PointerError("pointer generation does not match manifest generation")
        if manifest.version != pointer.version:
            raise PointerError("pointer version does not match manifest version")
        if manifest_digest != pointer.manifest_digest:
            raise PointerError(
                f"manifest digest mismatch: pointer={pointer.manifest_digest} file={manifest_digest}"
            )
        actual_bundle = manifest.fingerprint()
        if actual_bundle != pointer.bundle_fingerprint:
            raise PointerError("bundle fingerprint mismatch; pointer may reference tampered manifest")
        actual_set = manifest.shard_set_fingerprint()
        if actual_set != pointer.shard_set_fingerprint:
            raise PointerError("shard-set fingerprint mismatch")
        issues = manifest.validate_completeness(self.expected_shard_ids)
        if issues:
            raise BundleIncompleteError("manifest is not a complete shard set", issues)
        return manifest

    def load_manifest(
        self,
        manifest: BundleManifest,
        pointer: CurrentPointer | None = None,
        *,
        node_id: str = "",
    ) -> LoadedBundle:
        issues = manifest.validate_completeness(self.expected_shard_ids)
        if issues:
            raise BundleIncompleteError("refusing incomplete bundle", issues)
        started = time.perf_counter()
        mappings: dict[str, MappedShard] = {}
        verified_mmap = False
        try:
            for shard in sorted(manifest.shards, key=lambda item: item.shard_id):
                # Size/path checks are always cheap; a full file hash is only
                # needed when the mmap scan is not also verifying content.
                self.store.verify_object(
                    shard.digest,
                    shard.size,
                    full_hash=self.verify_hashes and not self.scan_mappings,
                )
                mapping = MappedShard(shard, self.store.object_path(shard.digest))
                if self.scan_mappings:
                    mapped_digest = mapping.digest()
                    if mapped_digest != shard.digest:
                        raise ArtifactDigestMismatch(shard.shard_id, shard.digest, mapped_digest)
                    verified_mmap = True
                mappings[shard.shard_id] = mapping
            elapsed = time.perf_counter() - started
            return LoadedBundle(
                manifest=manifest,
                pointer=pointer,
                mappings=mappings,
                load_seconds=elapsed,
                peak_rss_bytes=peak_rss_bytes(),
                verified_mmap=verified_mmap,
                node_id=node_id,
            )
        except BaseException:
            for mapping in mappings.values():
                mapping.close()
            raise

    def load_pointer(self, pointer: CurrentPointer, *, node_id: str = "") -> LoadedBundle:
        manifest = self.validate_pointer(pointer)
        return self.load_manifest(manifest, pointer=pointer, node_id=node_id)

    def load_current(self, *, node_id: str = "") -> LoadedBundle:
        pointer = self.pointers.require()
        return self.load_pointer(pointer, node_id=node_id)

    def load_generation(self, generation_id: str, *, node_id: str = "") -> LoadedBundle:
        manifest = self.store.read_manifest_by_generation(generation_id)
        return self.load_manifest(manifest, node_id=node_id)


class ArtifactDigestMismatch(Exception):
    def __init__(self, shard_id: str, expected: str, actual: str):
        super().__init__(
            f"mmap digest mismatch for {shard_id}: expected={expected[:12]} actual={actual[:12]}"
        )
        self.shard_id = shard_id
        self.expected = expected
        self.actual = actual


class ShardHandle:
    """One logical reader reference to a cached mapped shard."""

    def __init__(self, artifact: ShardArtifact, mapping: MappedShard, registry: "ReferenceRegistry"):
        self.artifact = artifact
        self.mapping = mapping
        self._registry = registry
        self.released = False

    def read(self, offset: int, length: int) -> bytes:
        return self.mapping.read(offset, length)

    def release(self) -> None:
        if self.released:
            return
        self.released = True
        self._registry.release(self)


class ReferenceRegistry:
    """Reference-counted mapping cache used by long-lived node processes."""

    def __init__(self, store: ArtifactStore, *, verify_hashes: bool = True):
        self.store = store
        self.verify_hashes = verify_hashes
        self._mappings: dict[str, MappedShard] = {}
        self._references: dict[str, int] = {}

    def acquire(self, artifact: ShardArtifact) -> ShardHandle:
        key = artifact.digest
        if key not in self._mappings:
            self.store.verify_object(artifact.digest, artifact.size, full_hash=False)
            mapping = MappedShard(artifact, self.store.object_path(key))
            mapped_digest = mapping.digest()
            if mapped_digest != artifact.digest:
                mapping.close()
                raise ArtifactDigestMismatch(artifact.shard_id, artifact.digest, mapped_digest)
            self._mappings[key] = mapping
            self._references[key] = 0
        self._references[key] += 1
        return ShardHandle(artifact, self._mappings[key], self)

    def release(self, handle: ShardHandle) -> None:
        key = handle.artifact.digest
        self._references[key] = max(0, self._references.get(key, 0) - 1)

    def reference_count(self, digest: str) -> int:
        return self._references.get(digest, 0)

    def reap(self, active_digests: Iterable[str]) -> list[str]:
        """Close unreferenced mappings that are not part of the active set."""
        active = set(active_digests)
        closed: list[str] = []
        for digest in list(self._mappings):
            if self._references.get(digest, 0) <= 0 and digest not in active:
                self._mappings[digest].close()
                del self._mappings[digest]
                self._references.pop(digest, None)
                closed.append(digest)
        return closed

    def mapped_digests(self) -> set[str]:
        return set(self._mappings)

    def close_all(self) -> None:
        for mapping in self._mappings.values():
            mapping.close()
        self._mappings.clear()
        self._references.clear()
