"""Command line entry point for acceptance and local checks."""

from __future__ import annotations

import argparse
from pathlib import Path

from .acceptance import AcceptanceConfig, run_acceptance
from . import __version__


PROFILE_PRESETS = {
    "tiny": {
        "shard_mib": 1,
        "shard_count": 4,
        "nodes": 2,
        "patch_shards": 2,
        "race_iterations": 1,
        "enforce_resource_gates": False,
    },
    "quick": {
        "shard_mib": 16,
        "shard_count": 8,
        "nodes": 4,
        "patch_shards": 2,
        "race_iterations": 2,
    },
    "standard": {
        "shard_mib": 32,
        "shard_count": 8,
        "nodes": 4,
        "patch_shards": 2,
        "race_iterations": 3,
    },
    "full": {
        "shard_mib": 64,
        "shard_count": 8,
        "nodes": 8,
        "patch_shards": 3,
        "race_iterations": 4,
    },
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="validate.py",
        description="Validate atomic base+patch model shard loading and multi-node acceptance.",
    )
    parser.add_argument("--version", action="version", version=f"model-patch-loader {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    accept = sub.add_parser("acceptance", help="run real-file multi-process acceptance")
    accept.add_argument("--profile", choices=sorted(PROFILE_PRESETS), default="standard")
    accept.add_argument("--workdir", default=".acceptance-work/acceptance")
    accept.add_argument("--report", default="artifacts/model-patch-acceptance-report.json")
    accept.add_argument("--nodes", type=int)
    accept.add_argument("--shards", type=int)
    accept.add_argument("--shard-mib", type=int)
    accept.add_argument("--patch-shards", type=int)
    accept.add_argument("--race-iterations", type=int)
    accept.add_argument("--timeout", type=float, default=10.0)
    accept.add_argument("--memory-ratio", type=float, default=1.2)
    accept.add_argument("--clean-workdir", action="store_true")
    return parser


def config_from_args(args: argparse.Namespace) -> AcceptanceConfig:
    preset = dict(PROFILE_PRESETS[args.profile])
    overrides = {
        "nodes": args.nodes,
        "shard_count": args.shards,
        "shard_mib": args.shard_mib,
        "patch_shards": args.patch_shards,
        "race_iterations": args.race_iterations,
        "timeout_s": args.timeout,
        "memory_ratio": args.memory_ratio,
        "clean_workdir": args.clean_workdir,
    }
    for key, value in overrides.items():
        if value is not None:
            preset[key] = value
    return AcceptanceConfig(
        workdir=Path(args.workdir),
        report_path=Path(args.report) if args.report != "-" else None,
        profile=args.profile,
        **preset,
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "acceptance":
        config = config_from_args(args)
        report = run_acceptance(config)
        return 0 if report.get("ok") else 1
    parser.error(f"unknown command {args.command!r}")
    return 2
