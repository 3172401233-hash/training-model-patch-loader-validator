"""Real-file, multi-process acceptance harness for the patch loader."""

from __future__ import annotations

import json
import os
import platform
import select
import shutil
import subprocess
import sys
import time
import traceback
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .errors import BundleIncompleteError
from .legacy import LegacyPointerStore, LegacyShardPointer, NaiveShardLoader, detect_partial_switch
from .loader import StrictModelLoader
from .manifest import BundleManifest, CurrentPointer, ModelSpec
from .pointer import CurrentPointerStore
from .store import ArtifactStore
from .util import atomic_write_json

REPO_ROOT = Path(__file__).resolve().parent.parent
MIB = 1024 * 1024
MODEL_NAME = "training-model"


@dataclass
class AcceptanceConfig:
    workdir: Path = Path(".acceptance-work/acceptance")
    report_path: Path | None = Path("artifacts/model-patch-acceptance-report.json")
    profile: str = "standard"
    model_name: str = MODEL_NAME
    nodes: int = 4
    shard_count: int = 8
    shard_mib: int = 16
    patch_shards: int = 2
    race_iterations: int = 3
    timeout_s: float = 10.0
    memory_ratio: float = 1.2
    clean_workdir: bool = False
    barrier_timeout_s: float = 30.0
    process_timeout_s: float = 90.0
    enforce_resource_gates: bool = True

    @property
    def shard_bytes(self) -> int:
        return self.shard_mib * MIB

    @property
    def base_size_bytes(self) -> int:
        return self.shard_count * self.shard_bytes

    def to_report_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["workdir"] = str(self.workdir)
        value["report_path"] = str(self.report_path) if self.report_path else None
        value["shard_bytes"] = self.shard_bytes
        value["base_size_bytes"] = self.base_size_bytes
        return value


@dataclass
class BuildState:
    config: AcceptanceConfig
    workdir: Path
    root: Path
    spec: ModelSpec
    source_dir: Path
    store: ArtifactStore
    pointers: CurrentPointerStore
    v1: BundleManifest
    v2: BundleManifest
    v1_pointer: CurrentPointer
    v2_pointer: CurrentPointer | None = None


@dataclass
class Wave:
    name: str
    barrier: Path
    results_dir: Path
    logs_dir: Path
    processes: list[tuple[subprocess.Popen, Any, str, Path, Path]] = field(default_factory=list)


class AcceptanceFailure(RuntimeError):
    pass


def _node_environment() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUNBUFFERED"] = "1"
    return env


def write_deterministic_file(path: Path, size: int, seed: int) -> None:
    """Write a real file of exactly ``size`` bytes with reproducible content."""
    path.parent.mkdir(parents=True, exist_ok=True)
    block_size = MIB
    pattern = bytes(
        (index * 37 + seed * 101 + (index >> 8)) & 0xFF for index in range(block_size)
    )
    remaining = size
    with open(path, "wb") as handle:
        while remaining > 0:
            chunk_size = min(block_size, remaining)
            handle.write(pattern[:chunk_size])
            remaining -= chunk_size
        handle.flush()
        os.fsync(handle.fileno())


def build_fixture(config: AcceptanceConfig) -> BuildState:
    workdir = config.workdir.resolve()
    if config.clean_workdir and workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    root = workdir / "cluster"
    source_dir = workdir / "source"
    root.mkdir(parents=True, exist_ok=True)
    source_dir.mkdir(parents=True, exist_ok=True)

    store = ArtifactStore(root)
    pointers = CurrentPointerStore(root, config.model_name)
    shard_ids = [f"shard-{index:02d}" for index in range(config.shard_count)]
    if config.patch_shards > config.shard_count:
        raise ValueError("patch_shards cannot exceed shard_count")

    base_artifacts = []
    base_source = source_dir / "base"
    for index, shard_id in enumerate(shard_ids):
        source_path = base_source / f"{shard_id}.bin"
        write_deterministic_file(source_path, config.shard_bytes, seed=100 + index)
        artifact = store.import_file(
            source_path,
            shard_id=shard_id,
            role="base",
            generation_id="base-set-v1",
        )
        base_artifacts.append(artifact)

    patch_artifacts: dict[str, Any] = {}
    patch_source = source_dir / "patch"
    for index in range(config.patch_shards):
        shard_id = shard_ids[index]
        source_path = patch_source / f"{shard_id}-patch.bin"
        write_deterministic_file(source_path, config.shard_bytes, seed=900 + index)
        artifact = store.import_file(
            source_path,
            shard_id=shard_id,
            role="patch",
            generation_id="patch-set-v2",
            patch_id=f"patch-{index:02d}",
        )
        patch_artifacts[shard_id] = artifact

    v2_shards = [
        patch_artifacts[artifact.shard_id] if artifact.shard_id in patch_artifacts else artifact
        for artifact in base_artifacts
    ]
    v1 = BundleManifest(
        model=config.model_name,
        version="v1-base",
        generation_id="bundle-v1-base",
        shards=tuple(base_artifacts),
        base_generation_id="base-set-v1",
        note="Complete base shard set",
    )
    v2 = BundleManifest(
        model=config.model_name,
        version="v2-patch",
        generation_id="bundle-v2-patch",
        shards=tuple(v2_shards),
        base_generation_id=v1.generation_id,
        patch_generation_id="patch-set-v2",
        note="Complete base plus incremental patch replacement set",
    )
    spec = ModelSpec(
        model=config.model_name,
        shard_ids=tuple(shard_ids),
        shard_size_bytes=config.shard_bytes,
        base_total_bytes=config.base_size_bytes,
        shard_count=config.shard_count,
        patch_shard_count=config.patch_shards,
    )
    atomic_write_json(pointers.model_dir / "spec.json", spec.to_dict())
    v1_pointer = pointers.publish_manifest(
        store, v1, change_kind="initial", change_id="initial-v1"
    )
    return BuildState(
        config=config,
        workdir=workdir,
        root=root,
        spec=spec,
        source_dir=source_dir,
        store=store,
        pointers=pointers,
        v1=v1,
        v2=v2,
        v1_pointer=v1_pointer,
    )


def start_load_wave(state: BuildState, name: str, iterations: int) -> Wave:
    wave_dir = state.workdir / "waves" / name
    shutil.rmtree(wave_dir, ignore_errors=True)
    barrier = wave_dir / "barrier"
    results_dir = wave_dir / "results"
    logs_dir = wave_dir / "logs"
    barrier.mkdir(parents=True, exist_ok=True)
    results_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)
    wave = Wave(name=name, barrier=barrier, results_dir=results_dir, logs_dir=logs_dir)

    for index in range(state.config.nodes):
        node_id = f"{name}-{index:02d}"
        result_path = results_dir / f"{node_id}.json"
        log_path = logs_dir / f"{node_id}.log"
        command = [
            sys.executable,
            "-m",
            "model_patch_loader.node",
            "--root",
            str(state.root),
            "--model",
            state.config.model_name,
            "load",
            "--node-id",
            node_id,
            "--result",
            str(result_path),
            "--barrier",
            str(barrier),
            "--barrier-timeout",
            str(state.config.barrier_timeout_s),
            "--iterations",
            str(iterations),
        ]
        log_handle = open(log_path, "wb")
        process = subprocess.Popen(
            command,
            cwd=str(REPO_ROOT),
            env=_node_environment(),
            stdout=log_handle,
            stderr=subprocess.STDOUT,
        )
        wave.processes.append((process, log_handle, node_id, result_path, log_path))
    return wave


def wait_for_barrier_ready(wave: Wave, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        ready = list(wave.barrier.glob("ready-*"))
        if len(ready) >= len(wave.processes):
            return
        for process, _, node_id, _, log_path in wave.processes:
            if process.poll() is not None:
                tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
                raise AcceptanceFailure(f"node {node_id} exited before barrier:\n{tail}")
        time.sleep(0.02)
    raise AcceptanceFailure(f"barrier {wave.barrier} did not receive all ready nodes")


def release_barrier(wave: Wave) -> None:
    (wave.barrier / "go").write_text("go\n", encoding="utf-8")


def wait_wave(wave: Wave, timeout_s: float, *, expect_failure: bool = False) -> list[dict[str, Any]]:
    reports: list[dict[str, Any]] = []
    for process, log_handle, node_id, result_path, log_path in wave.processes:
        try:
            return_code = process.wait(timeout=timeout_s)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            log_handle.close()
            raise AcceptanceFailure(f"node {node_id} timed out after {timeout_s}s")
        log_handle.close()
        if result_path.exists():
            report = json.loads(result_path.read_text(encoding="utf-8"))
        else:
            report = None
        if not expect_failure and return_code != 0:
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-5000:]
            raise AcceptanceFailure(f"node {node_id} failed with code {return_code}:\n{tail}")
        if report is None:
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-5000:]
            raise AcceptanceFailure(f"node {node_id} wrote no result:\n{tail}")
        reports.append(report)
    return reports


def evaluate_wave(
    reports: list[dict[str, Any]],
    allowed_fingerprints: set[str],
    config: AcceptanceConfig,
) -> dict[str, Any]:
    violations = {"mixed": 0, "latency": 0, "memory": 0, "invalid": 0}
    max_load_seconds = 0.0
    max_peak_rss_bytes = 0
    max_memory_ratio = 0.0
    observed_fingerprints: set[str] = set()

    for report in reports:
        if not report.get("ok"):
            violations["invalid"] += 1
            continue
        peak_rss = int(report.get("peak_rss_bytes", 0) or 0)
        max_peak_rss_bytes = max(max_peak_rss_bytes, peak_rss)
        ratio = peak_rss / max(1, config.base_size_bytes)
        max_memory_ratio = max(max_memory_ratio, ratio)
        if config.enforce_resource_gates and ratio > config.memory_ratio:
            violations["memory"] += 1
        final = report.get("final") or {}
        if not final.get("complete"):
            violations["invalid"] += 1
        for iteration in report.get("iterations", []):
            fingerprint = iteration.get("bundle_fingerprint")
            observed_fingerprints.add(fingerprint)
            if fingerprint not in allowed_fingerprints:
                violations["mixed"] += 1
            load_seconds = float(iteration.get("load_seconds", 0.0))
            max_load_seconds = max(max_load_seconds, load_seconds)
            if config.enforce_resource_gates and load_seconds > config.timeout_s:
                violations["latency"] += 1

    return {
        "node_count": len(reports),
        "violations": violations,
        "max_load_seconds": round(max_load_seconds, 6),
        "max_peak_rss_bytes": max_peak_rss_bytes,
        "max_memory_ratio": round(max_memory_ratio, 4),
        "observed_fingerprints": sorted(observed_fingerprints),
    }


def _read_prefixed_line(stream: Any, prefix: str, timeout_s: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AcceptanceFailure(f"timed out waiting for {prefix} line")
        ready, _, _ = select.select([stream], [], [], min(remaining, 1.0))
        if not ready:
            continue
        line = stream.readline()
        if not line:
            raise AcceptanceFailure(f"process closed before {prefix} line")
        if line.startswith(prefix):
            return json.loads(line[len(prefix):].strip())


def run_mmap_lifecycle(state: BuildState) -> dict[str, Any]:
    command = [
        sys.executable,
        "-m",
        "model_patch_loader.node",
        "--root",
        str(state.root),
        "--model",
        state.config.model_name,
        "hold-generation",
        "--node-id",
        "mmap-holder",
        "--generation",
        state.v2.generation_id,
    ]
    process = subprocess.Popen(
        command,
        cwd=str(REPO_ROOT),
        env=_node_environment(),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    try:
        ready = _read_prefixed_line(process.stdout, "READY ", state.config.process_timeout_s)
        maps_path = Path(f"/proc/{process.pid}/maps")
        maps_text = maps_path.read_text(encoding="ascii", errors="replace") if maps_path.exists() else ""
        old_digests = {shard.digest for shard in state.v1.shards}
        retired_paths = [
            str(state.store.object_path(shard.digest))
            for shard in state.v2.shards
            if shard.digest not in old_digests
        ]
        maps_present = {path: (path in maps_text) for path in retired_paths}

        rollback_pointer = state.pointers.rollback_to(
            state.v1_pointer, reason="acceptance-patch-rollback"
        )
        if process.stdin is None:
            raise AcceptanceFailure("hold process stdin unavailable")
        process.stdin.write("release\n")
        process.stdin.flush()
        released = _read_prefixed_line(process.stdout, "RELEASED ", state.config.process_timeout_s)
        try:
            return_code = process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise AcceptanceFailure("mmap holder did not exit after release")
        stderr = process.stderr.read() if process.stderr else ""
        if return_code != 0:
            raise AcceptanceFailure(f"mmap holder exited {return_code}: {stderr[-4000:]}")
        if not all(maps_present.values()):
            raise AcceptanceFailure(f"retired mappings were not visible while held: {maps_present}")
        if not released.get("ok") or released.get("remaining_retired_paths"):
            raise AcceptanceFailure(f"retired mappings remained after release: {released}")
        return {
            "ready": ready,
            "released": released,
            "retired_paths": retired_paths,
            "maps_present_while_held": maps_present,
            "rollback_generation": rollback_pointer.generation_id,
            "ok": True,
        }
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass


def _environment_info() -> dict[str, Any]:
    mem_total = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    return {
        "python": sys.version.split()[0],
        "executable": sys.executable,
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "memory_total_bytes": mem_total,
        "cwd": str(Path.cwd()),
    }


def run_acceptance(config: AcceptanceConfig) -> dict[str, Any]:
    started_at = time.perf_counter()
    started_iso = datetime.now(timezone.utc).isoformat()
    report: dict[str, Any] = {
        "schema": "model-patch-loader-acceptance/v1",
        "generated_at": started_iso,
        "job_uid": os.environ.get("FEEDBACK_JOB_UID", ""),
        "ok": False,
        "environment": _environment_info(),
        "config": config.to_report_dict(),
        "checks": [],
        "scenarios": {},
        "violations": {},
        "metrics": {},
        "gates": {},
    }
    checks: list[dict[str, Any]] = report["checks"]

    def record(name: str, ok: bool, detail: Any = None) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" :: {detail}" if isinstance(detail, str) else ""))

    state: BuildState | None = None
    v1_eval = v2_eval = race_eval = None
    legacy_assessment: dict[str, Any] | None = None
    bad_pointer_result: dict[str, Any] | None = None
    lifecycle: dict[str, Any] | None = None
    fatal = ""

    try:
        state = build_fixture(config)
        record(
            "real_file_fixture_created",
            state.root.exists() and config.base_size_bytes > 0,
            {
                "root": str(state.root),
                "base_model_size_bytes": config.base_size_bytes,
                "shard_size_bytes": config.shard_bytes,
                "shard_count": config.shard_count,
                "patch_shard_count": config.patch_shards,
                "source_bytes": sum(p.stat().st_size for p in state.source_dir.rglob("*") if p.is_file()),
            },
        )

        wave_v1 = start_load_wave(state, "v1-current", 1)
        wait_for_barrier_ready(wave_v1, config.barrier_timeout_s)
        release_barrier(wave_v1)
        v1_reports = wait_wave(wave_v1, config.process_timeout_s)
        v1_eval = evaluate_wave(v1_reports, {state.v1.fingerprint()}, config)
        report["scenarios"]["v1_concurrent"] = {"reports": v1_reports, "evaluation": v1_eval}
        record(
            "v1_all_nodes_load_exact_complete_set",
            v1_eval["violations"]["mixed"] == 0 and v1_eval["violations"]["invalid"] == 0
            and len(v1_reports) == config.nodes,
            v1_eval,
        )

        state.v2_pointer = state.pointers.publish_manifest(
            state.store,
            state.v2,
            change_kind="publish",
            change_id="patch-v2-fully-verified",
        )
        wave_v2 = start_load_wave(state, "v2-patch-current", 1)
        wait_for_barrier_ready(wave_v2, config.barrier_timeout_s)
        release_barrier(wave_v2)
        v2_reports = wait_wave(wave_v2, config.process_timeout_s)
        v2_eval = evaluate_wave(v2_reports, {state.v2.fingerprint()}, config)
        report["scenarios"]["v2_patch_concurrent"] = {"reports": v2_reports, "evaluation": v2_eval}
        record(
            "v2_patch_all_nodes_load_exact_complete_set",
            v2_eval["violations"]["mixed"] == 0 and v2_eval["violations"]["invalid"] == 0
            and len(v2_reports) == config.nodes,
            v2_eval,
        )

        race_wave = start_load_wave(state, "pointer-race", config.race_iterations)
        wait_for_barrier_ready(race_wave, config.barrier_timeout_s)
        release_barrier(race_wave)
        time.sleep(0.10)
        state.pointers.publish_manifest(
            state.store, state.v2, change_kind="publish", change_id="race-switch-v2-1"
        )
        time.sleep(0.20)
        state.pointers.rollback_to(state.v1_pointer, reason="race-rollback-1")
        time.sleep(0.20)
        state.pointers.publish_manifest(
            state.store, state.v2, change_kind="publish", change_id="race-switch-v2-2"
        )
        time.sleep(0.20)
        state.pointers.rollback_to(state.v1_pointer, reason="race-final-rollback")
        race_reports = wait_wave(race_wave, config.process_timeout_s * max(1, config.race_iterations))
        race_eval = evaluate_wave(
            race_reports,
            {state.v1.fingerprint(), state.v2.fingerprint()},
            config,
        )
        report["scenarios"]["pointer_switch_race"] = {"reports": race_reports, "evaluation": race_eval}
        record(
            "atomic_pointer_race_zero_mixed_or_wrong_set",
            race_eval["violations"]["mixed"] == 0 and race_eval["violations"]["invalid"] == 0,
            race_eval,
        )

        legacy_store = LegacyPointerStore(state.root, directory="legacy-pointers")
        for artifact in state.v1.shards:
            legacy_store.write(LegacyShardPointer.from_artifact(artifact, state.v1.version, True))
        changed_ids = {
            shard.shard_id
            for shard in state.v2.shards
            if shard.digest not in {base.digest for base in state.v1.shards}
        }
        changed_sorted = sorted(changed_ids)
        if len(changed_sorted) < 2:
            raise AcceptanceFailure("negative control requires at least two patch shards")
        # The faulty per-shard pointer switch updates only part of the patch
        # targets; another patch target is still served from the base set.
        partially_switched_ids = set(changed_sorted[:-1])
        for shard_id in sorted(partially_switched_ids):
            patch_artifact = next(shard for shard in state.v2.shards if shard.shard_id == shard_id)
            legacy_store.write(
                LegacyShardPointer.from_artifact(patch_artifact, state.v2.version, validated=False)
            )
        legacy_negative_setup = {
            "patch_targets": changed_sorted,
            "partially_switched": sorted(partially_switched_ids),
            "left_on_base": sorted(changed_ids - partially_switched_ids),
        }
        with NaiveShardLoader(legacy_store, map_files=True).load_all() as legacy_loaded:
            legacy_assessment = detect_partial_switch(legacy_loaded.pointers, state.v1, state.v2)
            mappings_real = all(
                mapping.size == pointer.size and Path(mapping.path).stat().st_ino == Path(
                    state.root / pointer.object_path
                ).stat().st_ino
                for pointer, mapping in zip(
                    legacy_loaded.pointers.values(), legacy_loaded.mappings.values()
                )
            )
        report["scenarios"]["legacy_negative_control"] = {
            "setup": legacy_negative_setup,
            "assessment": legacy_assessment,
        }
        record(
            "legacy_partial_switch_is_detected_as_mixed",
            bool(legacy_assessment["mixed"] and legacy_assessment["partial_switch"] and mappings_real),
            {
                "setup": legacy_negative_setup,
                "assessment": legacy_assessment,
                "real_mmap_files": mappings_real,
            },
        )

        bad_manifest = replace(
            state.v2,
            generation_id="bundle-incomplete-bad",
            shards=tuple(state.v2.shards[:-1]),
            note="Fault injection: one required shard omitted before publication",
        )
        bad_manifest_path, bad_digest = state.store.write_manifest(bad_manifest)
        bad_pointer = CurrentPointer(
            model=config.model_name,
            version=bad_manifest.version,
            generation_id=bad_manifest.generation_id,
            manifest_path=os.path.relpath(bad_manifest_path, state.root),
            manifest_digest=bad_digest,
            bundle_fingerprint=bad_manifest.fingerprint(),
            shard_set_fingerprint=bad_manifest.shard_set_fingerprint(),
            change_kind="fault-injection",
            change_id="incomplete-candidate",
        )
        strict_loader = StrictModelLoader(state.root, config.model_name)
        try:
            strict_loader.load_pointer(bad_pointer)
            bad_pointer_result = {"rejected": False}
        except BundleIncompleteError as exc:
            bad_pointer_result = {"rejected": True, "code": exc.code, "issues": exc.issues}
        except Exception as exc:  # Any fail-closed error is acceptable, but record it.
            bad_pointer_result = {"rejected": True, "code": type(exc).__name__, "error": str(exc)}
        report["scenarios"]["incomplete_candidate"] = bad_pointer_result
        record("incomplete_unverified_candidate_fails_closed", bool(bad_pointer_result.get("rejected")), bad_pointer_result)

        lifecycle = run_mmap_lifecycle(state)
        report["scenarios"]["mmap_rollback_lifecycle"] = lifecycle
        record(
            "rolled_back_patch_mappings_disappear_after_release",
            lifecycle["ok"] and not lifecycle["released"]["remaining_retired_paths"],
            {
                "closed_paths": lifecycle["released"]["closed_paths"],
                "remaining": lifecycle["released"]["remaining_retired_paths"],
            },
        )
    except Exception as exc:
        fatal = f"{type(exc).__name__}: {exc}"
        report["fatal_error"] = fatal
        report["traceback"] = traceback.format_exc()
        record("acceptance_execution", False, fatal)

    evaluations = [item for item in [v1_eval, v2_eval, race_eval] if item is not None]
    violations: dict[str, int] = {}
    for evaluation in evaluations:
        for key, value in evaluation["violations"].items():
            violations[key] = violations.get(key, 0) + int(value)
    if legacy_assessment is not None:
        violations["legacy_negative_mixed_detected"] = 1 if legacy_assessment["mixed"] else 0
    if bad_pointer_result is not None:
        violations["incomplete_candidate_accepted"] = 0 if bad_pointer_result.get("rejected") else 1
    if lifecycle is not None:
        violations["mmap_leak_after_release"] = len(
            lifecycle["released"].get("remaining_retired_paths", [])
        )
    report["violations"] = violations

    max_latency = max((item["max_load_seconds"] for item in evaluations), default=0.0)
    max_memory_ratio = max((item["max_memory_ratio"] for item in evaluations), default=0.0)
    max_rss = max((item["max_peak_rss_bytes"] for item in evaluations), default=0)
    report["metrics"] = {
        "elapsed_seconds": round(time.perf_counter() - started_at, 3),
        "max_load_seconds": max_latency,
        "timeout_seconds": config.timeout_s,
        "max_peak_rss_bytes": max_rss,
        "old_model_size_bytes": config.base_size_bytes,
        "max_memory_ratio": max_memory_ratio,
        "memory_ratio_limit": config.memory_ratio,
        "concurrent_nodes_per_wave": config.nodes,
        "real_shard_bytes_total": config.base_size_bytes,
    }

    latency_gate = max_latency <= config.timeout_s
    memory_gate = (
        max_memory_ratio <= config.memory_ratio
        if config.enforce_resource_gates
        else True
    )
    zero_mixed_gate = violations.get("mixed", 0) == 0 and violations.get("invalid", 0) == 0
    negative_gate = bool(
        legacy_assessment and legacy_assessment["mixed"] and legacy_assessment["partial_switch"]
    )
    incomplete_gate = bool(bad_pointer_result and bad_pointer_result.get("rejected"))
    mmap_gate = bool(lifecycle and lifecycle["ok"])
    execution_gate = not fatal and state is not None
    gates = {
        "complete_consistent_sets_only": zero_mixed_gate,
        "zero_mixed_and_wrong_version_switches": violations.get("mixed", 0) == 0,
        "load_latency_within_10s": latency_gate,
        "peak_memory_within_1_2x_old_model": memory_gate,
        "legacy_failure_detected": negative_gate,
        "incomplete_candidate_rejected": incomplete_gate,
        "old_mmap_released_after_refs": mmap_gate,
        "acceptance_executed": execution_gate,
    }
    if not config.enforce_resource_gates:
        gates["resource_gates_disabled_for_small_profile"] = True
    report["gates"] = gates
    report["ok"] = all(gates.values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()

    if config.report_path is not None:
        config.report_path.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(config.report_path, report)
        print(f"\nReport written: {config.report_path}")

    print("\nAcceptance gates:")
    for name, ok in gates.items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    print(
        f"\nSummary: ok={report['ok']} max_load={max_latency:.3f}s "
        f"max_memory_ratio={max_memory_ratio:.3f} "
        f"violations={json.dumps(violations, ensure_ascii=False)}"
    )
    return report
