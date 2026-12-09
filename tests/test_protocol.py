import unittest
from dataclasses import replace
from pathlib import Path

from model_patch_loader.errors import BundleIncompleteError, PointerError
from model_patch_loader.legacy import (
    LegacyPointerStore,
    LegacyShardPointer,
    NaiveShardLoader,
    detect_partial_switch,
)
from model_patch_loader.loader import ReferenceRegistry, StrictModelLoader
from model_patch_loader.manifest import CurrentPointer
from model_patch_loader.util import mapped_file_paths
from tests.helpers import make_fixture


class ProtocolTest(unittest.TestCase):
    def setUp(self):
        self.temporary, self.config, self.state = make_fixture()
        self.addCleanup(self.temporary.cleanup)
        self.loader = StrictModelLoader(self.state.root, self.config.model_name)

    def test_current_pointer_is_atomic_and_matches_manifest(self):
        pointer = self.state.pointers.read()
        self.assertIsNotNone(pointer)
        self.assertEqual(pointer.generation_id, self.state.v1.generation_id)
        manifest = self.loader.validate_pointer(pointer)
        self.assertEqual(manifest.fingerprint(), pointer.bundle_fingerprint)

    def test_strict_loader_loads_every_real_mmap_shard(self):
        with self.loader.load_current(node_id="unit") as bundle:
            self.assertEqual(bundle.bundle_fingerprint, self.state.v1.fingerprint())
            self.assertEqual(len(bundle.mappings), self.config.shard_count)
            for shard in self.state.v1.shards:
                mapping = bundle.mappings[shard.shard_id]
                self.assertEqual(mapping.size, shard.size)
                self.assertEqual(mapping.digest(), shard.digest)

    def test_publish_v2_and_rollback_are_all_or_nothing_pointer_switch(self):
        self.state.pointers.publish_manifest(
            self.state.store, self.state.v2, change_kind="publish"
        )
        with self.loader.load_current() as bundle:
            self.assertEqual(bundle.bundle_fingerprint, self.state.v2.fingerprint())

        self.state.pointers.rollback_to(self.state.v1_pointer, reason="unit-test")
        with self.loader.load_current() as bundle:
            self.assertEqual(bundle.bundle_fingerprint, self.state.v1.fingerprint())

    def test_incomplete_candidate_fails_closed_and_keeps_current(self):
        bad_manifest = replace(
            self.state.v2,
            generation_id="bundle-incomplete-unit",
            shards=tuple(self.state.v2.shards[:-1]),
        )
        path, digest = self.state.store.write_manifest(bad_manifest)
        bad_pointer = CurrentPointer(
            model=self.config.model_name,
            version=bad_manifest.version,
            generation_id=bad_manifest.generation_id,
            manifest_path=str(path.relative_to(self.state.root)),
            manifest_digest=digest,
            bundle_fingerprint=bad_manifest.fingerprint(),
            shard_set_fingerprint=bad_manifest.shard_set_fingerprint(),
        )
        with self.assertRaises(BundleIncompleteError):
            self.loader.load_pointer(bad_pointer)
        self.assertEqual(
            self.state.pointers.read().generation_id,
            self.state.v1.generation_id,
        )

    def test_tampered_pointer_fingerprint_is_rejected(self):
        pointer = self.state.pointers.require()
        tampered = replace(pointer, bundle_fingerprint="0" * 64)
        with self.assertRaises(PointerError):
            self.loader.validate_pointer(tampered)

    def test_reference_counted_retired_mapping_disappears_after_release(self):
        registry = ReferenceRegistry(self.state.store)
        handles = [registry.acquire(shard) for shard in self.state.v2.shards]
        old_digests = {shard.digest for shard in self.state.v1.shards}
        retired_paths = [
            str(self.state.store.object_path(shard.digest))
            for shard in self.state.v2.shards
            if shard.digest not in old_digests
        ]
        self.assertTrue(retired_paths)
        self.assertTrue(all(path in mapped_file_paths() for path in retired_paths))

        active_digests = {shard.digest for shard in self.state.v1.shards}
        for handle in handles:
            handle.release()
        closed = registry.reap(active_digests)
        self.assertTrue(set(closed) & {path_digest(path) for path in retired_paths})
        maps_after = mapped_file_paths()
        for path in retired_paths:
            self.assertNotIn(path, maps_after)
        registry.close_all()


def path_digest(path: str) -> str:
    return Path(path).name


class LegacyMixedSetTest(unittest.TestCase):
    def setUp(self):
        self.temporary, self.config, self.state = make_fixture()
        self.addCleanup(self.temporary.cleanup)

    def _write_legacy_set(self, directory: str, partial: bool):
        store = LegacyPointerStore(self.state.root, directory=directory)
        for artifact in self.state.v1.shards:
            store.write(LegacyShardPointer.from_artifact(artifact, self.state.v1.version, True))
        changed = sorted(
            {
                shard.shard_id
                for shard in self.state.v2.shards
                if shard.digest not in {base.digest for base in self.state.v1.shards}
            }
        )
        switched = changed[:-1] if partial else changed
        for shard_id in switched:
            artifact = next(shard for shard in self.state.v2.shards if shard.shard_id == shard_id)
            store.write(
                LegacyShardPointer.from_artifact(
                    artifact, self.state.v2.version, validated=partial
                )
            )
        return store, changed, switched

    def test_partial_per_shard_switch_is_detected_as_mixed(self):
        store, changed, switched = self._write_legacy_set("legacy-partial", True)
        with NaiveShardLoader(store, map_files=True).load_all() as loaded:
            assessment = detect_partial_switch(loaded.pointers, self.state.v1, self.state.v2)
        self.assertTrue(assessment["mixed"])
        self.assertEqual(assessment["status"], "partial-mixed")
        self.assertEqual(assessment["drifted_from_old"], switched)
        self.assertEqual(len(changed), self.config.patch_shards)

    def test_complete_generation_switch_is_not_mixed(self):
        store, _, _ = self._write_legacy_set("legacy-full", False)
        with NaiveShardLoader(store, map_files=False).load_all() as loaded:
            assessment = detect_partial_switch(loaded.pointers, self.state.v1, self.state.v2)
        self.assertFalse(assessment["mixed"])
        self.assertEqual(assessment["status"], "coherent-new")


if __name__ == "__main__":
    unittest.main()
