"""Deliberately unsafe legacy per-shard pointer path and mixed-set detector.

The production loader uses one atomic bundle pointer.  This module keeps the
old failure mode executable so acceptance and tests can prove that the
validator detects partial pointer switches instead of silently accepting a
mix of base and patch generations.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .manifest import BundleManifest, ShardArtifact
from .mmap_view import MappedShard
from .util import atomic_write_json, canonical_json, sha256_bytes


@dataclass
class LegacyShardPointer:
    shard_id: str
    generation_id: str
    version: str
    digest: str
    size: int
    object_path: str
    role: str = "base"
    validated: bool = True
    updated_at_ns: int = field(default_factory=time.time_ns)

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "generation_id": self.generation_id,
            "version": self.version,
            "digest": self.digest,
            "size": self.size,
            "object_path": self.object_path,
            "role": self.role,
            "validated": self.validated,
            "updated_at_ns": self.updated_at_ns,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "LegacyShardPointer":
        return cls(
            shard_id=str(value["shard_id"]),
            generation_id=str(value["generation_id"]),
            version=str(value.get("version", "")),
            digest=str(value["digest"]).lower(),
            size=int(value["size"]),
            object_path=str(value["object_path"]),
            role=str(value.get("role", "base")),
            validated=bool(value.get("validated", True)),
            updated_at_ns=int(value.get("updated_at_ns", time.time_ns())),
        )

    @classmethod
    def from_artifact(cls, artifact: ShardArtifact, version: str, validated: bool = True) -> "LegacyShardPointer":
        return cls(
            shard_id=artifact.shard_id,
            generation_id=artifact.generation_id or artifact.digest[:12],
            version=version,
            digest=artifact.digest,
            size=artifact.size,
            object_path=artifact.object_path,
            role=artifact.role,
            validated=validated,
        )


class LegacyPointerStore:
    """One independent pointer file per logical shard (the unsafe design)."""

    def __init__(self, root: str | Path, directory: str = "legacy-pointers"):
        self.root = Path(root)
        self.directory = self.root / directory
        self.directory.mkdir(parents=True, exist_ok=True)

    def _path(self, shard_id: str) -> Path:
        if "/" in shard_id or ".." in shard_id:
            raise ValueError(f"invalid shard id {shard_id!r}")
        return self.directory / f"{shard_id}.json"

    def write(self, pointer: LegacyShardPointer) -> None:
        atomic_write_json(self._path(pointer.shard_id), pointer.to_dict())

    def read_all(self) -> dict[str, LegacyShardPointer]:
        result: dict[str, LegacyShardPointer] = {}
        for path in sorted(self.directory.glob("*.json")):
            pointer = LegacyShardPointer.from_dict(json.loads(path.read_text(encoding="utf-8")))
            result[pointer.shard_id] = pointer
        return result


@dataclass
class LegacyLoadedSet:
    pointers: dict[str, LegacyShardPointer]
    mappings: dict[str, MappedShard] = field(default_factory=dict)

    def fingerprint(self) -> str:
        value = {
            shard_id: {"digest": pointer.digest, "generation_id": pointer.generation_id}
            for shard_id, pointer in sorted(self.pointers.items())
        }
        return sha256_bytes(canonical_json(value))

    def close(self) -> None:
        for mapping in self.mappings.values():
            mapping.close()
        self.mappings.clear()

    def __enter__(self) -> "LegacyLoadedSet":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class NaiveShardLoader:
    """Loads each shard from its own pointer without a bundle coherence gate."""

    def __init__(self, legacy_store: LegacyPointerStore, *, map_files: bool = True):
        self.legacy_store = legacy_store
        self.map_files = map_files

    def load_all(self) -> LegacyLoadedSet:
        pointers = self.legacy_store.read_all()
        loaded = LegacyLoadedSet(pointers=pointers)
        if not self.map_files:
            return loaded
        try:
            for shard_id, pointer in sorted(pointers.items()):
                path = self.legacy_store.root / pointer.object_path
                artifact = ShardArtifact(
                    shard_id=shard_id,
                    digest=pointer.digest,
                    size=pointer.size,
                    object_path=pointer.object_path,
                    role=pointer.role,
                    generation_id=pointer.generation_id,
                )
                loaded.mappings[shard_id] = MappedShard(artifact, path)
            return loaded
        except BaseException:
            loaded.close()
            raise


def _manifest_digest_map(manifest: BundleManifest) -> dict[str, str]:
    return {shard.shard_id: shard.digest for shard in manifest.shards}


def detect_partial_switch(
    loaded_pointers: dict[str, LegacyShardPointer] | dict[str, ShardArtifact],
    old_manifest: BundleManifest,
    new_manifest: BundleManifest,
) -> dict[str, Any]:
    """Classify a per-shard loaded set against two coherent bundle generations."""
    if isinstance(next(iter(loaded_pointers.values())), LegacyShardPointer):
        loaded = {
            shard_id: pointer.digest for shard_id, pointer in loaded_pointers.items()  # type: ignore[union-attr]
        }
        validated = {
            shard_id: bool(pointer.validated) for shard_id, pointer in loaded_pointers.items()  # type: ignore[union-attr]
        }
    else:
        loaded = {shard_id: artifact.digest for shard_id, artifact in loaded_pointers.items()}  # type: ignore[union-attr]
        validated = {shard_id: True for shard_id in loaded}

    old_map = _manifest_digest_map(old_manifest)
    new_map = _manifest_digest_map(new_manifest)
    old_matches: list[str] = []
    new_matches: list[str] = []
    drifted_from_old: list[str] = []
    unknown: list[str] = []
    unvalidated: list[str] = []

    for shard_id in sorted(loaded):
        digest = loaded[shard_id]
        if not validated.get(shard_id, True):
            unvalidated.append(shard_id)
        if old_map.get(shard_id) == digest:
            old_matches.append(shard_id)
        else:
            drifted_from_old.append(shard_id)
        if new_map.get(shard_id) == digest:
            new_matches.append(shard_id)
        if digest not in (old_map.get(shard_id), new_map.get(shard_id)):
            unknown.append(shard_id)

    complete_old = all(loaded.get(shard_id) == digest for shard_id, digest in old_map.items()) and set(loaded) == set(old_map)
    complete_new = all(loaded.get(shard_id) == digest for shard_id, digest in new_map.items()) and set(loaded) == set(new_map)
    partial = bool(drifted_from_old) and not complete_old and not complete_new
    mixed = partial or (bool(old_matches) and bool(new_matches) and not complete_new and not complete_old)
    if complete_old:
        status = "coherent-old"
    elif complete_new:
        status = "coherent-new"
    elif mixed:
        status = "partial-mixed"
    else:
        status = "incoherent"

    return {
        "mixed": mixed,
        "status": status,
        "loaded_fingerprint": sha256_bytes(canonical_json(loaded)),
        "old_fingerprint": old_manifest.shard_set_fingerprint(),
        "new_fingerprint": new_manifest.shard_set_fingerprint(),
        "old_matches": old_matches,
        "new_matches": new_matches,
        "drifted_from_old": drifted_from_old,
        "unknown_shards": unknown,
        "unvalidated_shards": unvalidated,
        "partial_switch": 0 < len(drifted_from_old) < len(old_map),
        "reason": "PARTIAL_POINTER_SWITCH" if mixed else status.upper(),
    }
