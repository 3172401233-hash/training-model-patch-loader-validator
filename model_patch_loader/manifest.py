"""Immutable bundle/manifest and atomic current-pointer models."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .errors import ManifestError
from .util import canonical_json, sha256_bytes

SCHEMA_VERSION = 1


def now_ns() -> int:
    return time.time_ns()


@dataclass(frozen=True)
class ShardArtifact:
    """One immutable logical shard resolved by a complete bundle."""

    shard_id: str
    digest: str
    size: int
    object_path: str
    role: str = "base"  # base or patch
    generation_id: str = ""
    patch_id: str = ""

    def __post_init__(self) -> None:
        if not self.shard_id or not isinstance(self.shard_id, str):
            raise ManifestError("shard_id must be a non-empty string")
        if len(self.digest) != 64 or any(c not in "0123456789abcdef" for c in self.digest):
            raise ManifestError(f"invalid sha256 digest for {self.shard_id!r}")
        if self.size < 0:
            raise ManifestError(f"negative size for {self.shard_id!r}")
        if not self.object_path or ".." in Path(self.object_path).parts:
            raise ManifestError(f"invalid object path for {self.shard_id!r}")
        if self.role not in ("base", "patch"):
            raise ManifestError(f"unsupported shard role {self.role!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "digest": self.digest,
            "size": self.size,
            "object_path": self.object_path,
            "role": self.role,
            "generation_id": self.generation_id,
            "patch_id": self.patch_id,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ShardArtifact":
        try:
            return cls(
                shard_id=str(value["shard_id"]),
                digest=str(value["digest"]).lower(),
                size=int(value["size"]),
                object_path=str(value["object_path"]),
                role=str(value.get("role", "base")),
                generation_id=str(value.get("generation_id", "")),
                patch_id=str(value.get("patch_id", "")),
            )
        except KeyError as exc:
            raise ManifestError(f"missing shard field: {exc.args[0]}") from exc
        except (TypeError, ValueError) as exc:
            raise ManifestError(f"invalid shard record: {exc}") from exc


@dataclass(frozen=True)
class BundleManifest:
    """A complete, immutable set of base and patch shard references."""

    model: str
    version: str
    generation_id: str
    shards: tuple[ShardArtifact, ...]
    created_at_ns: int = field(default_factory=now_ns)
    schema_version: int = SCHEMA_VERSION
    base_generation_id: str | None = None
    patch_generation_id: str | None = None
    note: str = ""

    def __post_init__(self) -> None:
        if not self.model or not self.version or not self.generation_id:
            raise ManifestError("model, version and generation_id are required")
        if self.schema_version != SCHEMA_VERSION:
            raise ManifestError(f"unsupported manifest schema {self.schema_version}")
        ids = [shard.shard_id for shard in self.shards]
        if len(ids) != len(set(ids)):
            raise ManifestError("manifest contains duplicate shard ids")
        if not ids:
            raise ManifestError("manifest must contain at least one shard")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "model": self.model,
            "version": self.version,
            "generation_id": self.generation_id,
            "created_at_ns": self.created_at_ns,
            "base_generation_id": self.base_generation_id,
            "patch_generation_id": self.patch_generation_id,
            "note": self.note,
            "shards": [shard.to_dict() for shard in self.shards],
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "BundleManifest":
        if not isinstance(value, dict):
            raise ManifestError("manifest must be a JSON object")
        try:
            shards = tuple(ShardArtifact.from_dict(item) for item in value.get("shards", []))
            return cls(
                model=str(value["model"]),
                version=str(value["version"]),
                generation_id=str(value["generation_id"]),
                shards=shards,
                created_at_ns=int(value.get("created_at_ns", now_ns())),
                schema_version=int(value.get("schema_version", SCHEMA_VERSION)),
                base_generation_id=value.get("base_generation_id"),
                patch_generation_id=value.get("patch_generation_id"),
                note=str(value.get("note", "")),
            )
        except KeyError as exc:
            raise ManifestError(f"missing manifest field: {exc.args[0]}") from exc
        except (TypeError, ValueError) as exc:
            raise ManifestError(f"invalid manifest: {exc}") from exc

    def fingerprint(self) -> str:
        return sha256_bytes(canonical_json(self.to_dict()))

    def shard_set_fingerprint(self) -> str:
        values = [
            {
                "shard_id": shard.shard_id,
                "digest": shard.digest,
                "size": shard.size,
                "role": shard.role,
            }
            for shard in sorted(self.shards, key=lambda item: item.shard_id)
        ]
        return sha256_bytes(canonical_json(values))

    def shard_ids(self) -> list[str]:
        return sorted(shard.shard_id for shard in self.shards)

    def total_bytes(self) -> int:
        return sum(shard.size for shard in self.shards)

    def validate_completeness(self, expected_shard_ids: list[str] | set[str] | None = None) -> list[str]:
        issues: list[str] = []
        actual = set(self.shard_ids())
        if expected_shard_ids is not None:
            expected = set(expected_shard_ids)
            missing = sorted(expected - actual)
            extra = sorted(actual - expected)
            if missing:
                issues.append(f"missing shards: {','.join(missing)}")
            if extra:
                issues.append(f"unexpected shards: {','.join(extra)}")
        digests = {shard.digest for shard in self.shards}
        if len(digests) != len(self.shards) and expected_shard_ids is None:
            # Same content may legitimately back multiple logical shards only if
            # their identities differ; for this model each shard is distinct.
            issues.append("duplicate artifact digest in bundle")
        return issues


@dataclass(frozen=True)
class CurrentPointer:
    """Atomic pointer to one complete immutable bundle manifest."""

    model: str
    version: str
    generation_id: str
    manifest_path: str
    manifest_digest: str
    bundle_fingerprint: str
    shard_set_fingerprint: str
    published_at_ns: int = field(default_factory=now_ns)
    change_id: str = ""
    change_kind: str = "publish"  # publish, rollback, repair
    publisher: str = "model-patch-loader"
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "model": self.model,
            "version": self.version,
            "generation_id": self.generation_id,
            "manifest_path": self.manifest_path,
            "manifest_digest": self.manifest_digest,
            "bundle_fingerprint": self.bundle_fingerprint,
            "shard_set_fingerprint": self.shard_set_fingerprint,
            "published_at_ns": self.published_at_ns,
            "change_id": self.change_id,
            "change_kind": self.change_kind,
            "publisher": self.publisher,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "CurrentPointer":
        if not isinstance(value, dict):
            raise PointerError("current pointer must be a JSON object")
        try:
            return cls(
                model=str(value["model"]),
                version=str(value["version"]),
                generation_id=str(value["generation_id"]),
                manifest_path=str(value["manifest_path"]),
                manifest_digest=str(value["manifest_digest"]).lower(),
                bundle_fingerprint=str(value["bundle_fingerprint"]).lower(),
                shard_set_fingerprint=str(value["shard_set_fingerprint"]).lower(),
                published_at_ns=int(value.get("published_at_ns", now_ns())),
                change_id=str(value.get("change_id", "")),
                change_kind=str(value.get("change_kind", "publish")),
                publisher=str(value.get("publisher", "model-patch-loader")),
                schema_version=int(value.get("schema_version", SCHEMA_VERSION)),
            )
        except KeyError as exc:
            raise PointerError(f"missing pointer field: {exc.args[0]}") from exc
        except (TypeError, ValueError) as exc:
            raise PointerError(f"invalid current pointer: {exc}") from exc


@dataclass(frozen=True)
class ModelSpec:
    """Logical shard identity and the old/base model size used by SLO gates."""

    model: str
    shard_ids: tuple[str, ...]
    shard_size_bytes: int
    base_total_bytes: int
    shard_count: int
    patch_shard_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "shard_ids": list(self.shard_ids),
            "shard_size_bytes": self.shard_size_bytes,
            "base_total_bytes": self.base_total_bytes,
            "shard_count": self.shard_count,
            "patch_shard_count": self.patch_shard_count,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ModelSpec":
        shard_ids = tuple(str(item) for item in value["shard_ids"])
        shard_size = int(value["shard_size_bytes"])
        base_total = int(value["base_total_bytes"])
        if not shard_ids or shard_size <= 0 or base_total <= 0:
            raise ManifestError("invalid model spec")
        return cls(
            model=str(value["model"]),
            shard_ids=shard_ids,
            shard_size_bytes=shard_size,
            base_total_bytes=base_total,
            shard_count=int(value.get("shard_count", len(shard_ids))),
            patch_shard_count=int(value.get("patch_shard_count", 0)),
        )
