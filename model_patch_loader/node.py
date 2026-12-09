"""Independent node process entry point for real multi-process acceptance."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
from pathlib import Path

from .loader import ReferenceRegistry, StrictModelLoader
from .util import atomic_write_json, mapped_file_paths, peak_rss_bytes


def _wait_for_barrier(barrier: str, node_id: str, timeout_s: float) -> None:
    barrier_path = Path(barrier)
    barrier_path.mkdir(parents=True, exist_ok=True)
    ready = barrier_path / f"ready-{node_id}"
    ready.write_text(f"{os.getpid()}\n", encoding="utf-8")
    deadline = time.monotonic() + timeout_s
    go = barrier_path / "go"
    while not go.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"barrier {barrier} was not released for {node_id}")
        time.sleep(0.005)


def _write_error(result_path: str | None, node_id: str, exc: BaseException) -> int:
    payload = {
        "ok": False,
        "pid": os.getpid(),
        "node_id": node_id,
        "error_code": getattr(exc, "code", type(exc).__name__),
        "error": str(exc),
        "traceback": traceback.format_exc(),
    }
    if result_path:
        try:
            atomic_write_json(result_path, payload)
        except Exception:
            pass
    print(json.dumps(payload, ensure_ascii=False), file=sys.stderr, flush=True)
    return 2


def cmd_load(args: argparse.Namespace) -> int:
    if args.barrier:
        _wait_for_barrier(args.barrier, args.node_id, args.barrier_timeout)

    loader = StrictModelLoader(
        args.root,
        args.model,
        verify_hashes=not args.no_verify_hash,
        scan_mappings=not args.no_scan,
    )
    iterations: list[dict] = []
    final = None
    for index in range(max(1, args.iterations)):
        bundle = (
            loader.load_generation(args.generation, node_id=args.node_id)
            if args.generation
            else loader.load_current(node_id=args.node_id)
        )
        try:
            summary = {
                "index": index,
                "version": bundle.manifest.version,
                "generation_id": bundle.manifest.generation_id,
                "bundle_fingerprint": bundle.bundle_fingerprint,
                "shard_set_fingerprint": bundle.shard_set_fingerprint,
                "shard_count": len(bundle.mappings),
                "total_bytes": bundle.manifest.total_bytes(),
                "load_seconds": round(bundle.load_seconds, 6),
                "peak_rss_bytes": peak_rss_bytes(),
                "complete": True,
                "mixed": False,
            }
            iterations.append(summary)
            if index == args.iterations - 1:
                final = bundle.result_dict()
        finally:
            bundle.close()

    report = {
        "ok": True,
        "pid": os.getpid(),
        "node_id": args.node_id,
        "iterations": iterations,
        "max_load_seconds": max(item["load_seconds"] for item in iterations),
        "peak_rss_bytes": max(item["peak_rss_bytes"] for item in iterations),
        "final": final,
    }
    if args.result:
        atomic_write_json(args.result, report)
    print(json.dumps(report, ensure_ascii=False), flush=True)
    return 0


def cmd_hold(args: argparse.Namespace) -> int:
    loader = StrictModelLoader(
        args.root,
        args.model,
        verify_hashes=not args.no_verify_hash,
        scan_mappings=not args.no_scan,
    )
    manifest = loader.store.read_manifest_by_generation(args.generation)
    registry = ReferenceRegistry(loader.store, verify_hashes=not args.no_verify_hash)
    handles = []
    started = time.perf_counter()
    try:
        for shard in manifest.shards:
            handles.append(registry.acquire(shard))
        load_seconds = time.perf_counter() - started
        mapped_paths = sorted(
            str(loader.store.object_path(digest)) for digest in registry.mapped_digests()
        )
        ready = {
            "type": "ready",
            "ok": True,
            "pid": os.getpid(),
            "node_id": args.node_id,
            "generation_id": manifest.generation_id,
            "version": manifest.version,
            "load_seconds": round(load_seconds, 6),
            "peak_rss_bytes": peak_rss_bytes(),
            "mapped_digests": sorted(registry.mapped_digests()),
            "mapped_paths": mapped_paths,
        }
        print("READY " + json.dumps(ready, ensure_ascii=False), flush=True)

        command = sys.stdin.readline()
        if command.strip() != "release":
            raise RuntimeError(f"unexpected hold command: {command!r}")

        active_digests: set[str] = set()
        pointer = loader.pointers.read()
        if pointer is not None:
            active_manifest, _, _ = loader.store.read_manifest_file(pointer.manifest_path)
            active_digests = {shard.digest for shard in active_manifest.shards}

        for handle in handles:
            handle.release()
        closed_digests = registry.reap(active_digests)
        maps_after = mapped_file_paths()
        closed_paths = [str(loader.store.object_path(digest)) for digest in closed_digests]
        remaining = [path for path in closed_paths if path in maps_after]
        released = {
            "type": "released",
            "ok": not remaining,
            "pid": os.getpid(),
            "closed_digests": closed_digests,
            "closed_paths": closed_paths,
            "remaining_retired_paths": remaining,
            "maps_path_count": len(maps_after),
        }
        print("RELEASED " + json.dumps(released, ensure_ascii=False), flush=True)
        return 0 if not remaining else 3
    finally:
        for handle in handles:
            handle.release()
        registry.close_all()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m model_patch_loader.node")
    parser.add_argument("--root", required=True)
    parser.add_argument("--model", default="training-model")
    subparsers = parser.add_subparsers(dest="command", required=True)

    load = subparsers.add_parser("load", help="load current or a named generation")
    load.add_argument("--node-id", default="node")
    load.add_argument("--result")
    load.add_argument("--barrier")
    load.add_argument("--barrier-timeout", type=float, default=30.0)
    load.add_argument("--iterations", type=int, default=1)
    load.add_argument("--generation")
    load.add_argument("--no-verify-hash", action="store_true")
    load.add_argument("--no-scan", action="store_true")
    load.set_defaults(func=cmd_load)

    hold = subparsers.add_parser("hold-generation", help="hold mappings until stdin release")
    hold.add_argument("--node-id", default="hold")
    hold.add_argument("--generation", required=True)
    hold.add_argument("--no-verify-hash", action="store_true")
    hold.add_argument("--no-scan", action="store_true")
    hold.set_defaults(func=cmd_hold)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except Exception as exc:
        result_path = getattr(args, "result", None)
        node_id = getattr(args, "node_id", "node")
        return _write_error(result_path, node_id, exc)


if __name__ == "__main__":
    raise SystemExit(main())
