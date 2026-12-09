from __future__ import annotations

import tempfile
from pathlib import Path

from model_patch_loader.acceptance import AcceptanceConfig, build_fixture


def make_fixture(**overrides):
    temporary = tempfile.TemporaryDirectory(prefix="model-patch-test-")
    workdir = Path(temporary.name) / "work"
    config = AcceptanceConfig(
        workdir=workdir,
        report_path=None,
        profile="tiny",
        nodes=2,
        shard_count=4,
        shard_mib=1,
        patch_shards=2,
        race_iterations=1,
        clean_workdir=True,
        enforce_resource_gates=False,
        process_timeout_s=30,
        **overrides,
    )
    state = build_fixture(config)
    return temporary, config, state
