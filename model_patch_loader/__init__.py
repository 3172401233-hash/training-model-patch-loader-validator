"""Training model patch/shard atomic loader and acceptance validator.

The package implements a fail-closed protocol for base shards, incremental
patch shards, immutable manifests and an atomic current pointer.  It uses
only the Python standard library and real local files plus ``mmap``.
"""

from .errors import (
    BundleIncompleteError,
    LoaderError,
    ManifestError,
    PointerError,
    ArtifactError,
)
from .manifest import BundleManifest, CurrentPointer, ShardArtifact, ModelSpec
from .store import ArtifactStore
from .pointer import CurrentPointerStore
from .mmap_view import MappedShard
from .loader import StrictModelLoader, ReferenceRegistry, ShardHandle, LoadedBundle
from .legacy import LegacyPointerStore, NaiveShardLoader, detect_partial_switch

__version__ = "1.0.0"

__all__ = [
    "__version__",
    "LoaderError",
    "ManifestError",
    "PointerError",
    "ArtifactError",
    "BundleIncompleteError",
    "BundleManifest",
    "CurrentPointer",
    "ShardArtifact",
    "ModelSpec",
    "ArtifactStore",
    "CurrentPointerStore",
    "MappedShard",
    "StrictModelLoader",
    "ReferenceRegistry",
    "ShardHandle",
    "LoadedBundle",
    "LegacyPointerStore",
    "NaiveShardLoader",
    "detect_partial_switch",
]
