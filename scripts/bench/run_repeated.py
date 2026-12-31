#!/usr/bin/env python3
"""Trigger bench_capability_transfer with warmup + N measured runs; write medians.

Host-side driver. Requires the compose stack up and connections configured.
Never invents timings — only aggregates JSON written by the DAG.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "include" / "results"
CAP_JSON = RESULTS / "bench_capability_transfer.json"
RAW_JSONL = RESULTS / "bench_capability_transfer_runs.jsonl"
SUMMARY_JSON = RESULTS / "bench_capability_transfer_summary.json"

TIMED_KEYS = [
    "stock_generic_transfer_libpq",
    "stock_generic_transfer_adbc",
    "stock_generic_transfer_odbc",
    "capability_generic_transfer_adbc_columnar",
    "adbc_arrow_transfer_dest_ingest",
    "postgres_copy_transfer",
]


def _compose_ps_q(service: str) -> str:
    out = subprocess.check_output(
        ["docker", "compose", "ps", "-q", service],
        cwd=REPO,
        text=True,
    ).strip()
    if not out:
        raise SystemExit(f"container for {service} not found; run just up first")
    return out.splitlines()[0]


def airflow_cli(container: str, *args: str) -> str:
    cmd = [
        "docker",
        "exec",
        "-e",
        "PYTHONWARNINGS=ignore",
        "-e",
        "AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR",
        container,
        "airflow",
        *args,
    ]
    return subprocess.check_output(cmd, cwd=REPO, text=True)


def parse_run_id(trigger_json: str) -> str:
    # AF 3 may emit object or one-element array; strip non-JSON chatter.
    lines = [ln for ln in trigger_json.splitlines() if ln.startswith(("{", "["))]
    if not lines:
        raise SystemExit(f"could not parse trigger output:\n{trigger_json}")
    payload = json.loads(lines[0])
    if isinstance(payload, list):
        payload = payload[0]
    run_id = payload.get("dag_run_id") or payload.get("run_id")
    if not run_id:
        raise SystemExit(f"no run_id in {payload}")
    return run_id


def wait_for_run(container: str, dag_id: str, run_id: str, timeout: int) -> str:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            state = airflow_cli(container, "dags", "state", dag_id, run_id).strip()
        except subprocess.CalledProcessError:
            state = ""
        for token in (
            "success",
            "failed",
            "running",
            "queued",
            "up_for_retry",
            "up_for_reschedule",
            "restarting",
        ):
            if token in state.splitlines()[-1:]:
                state = token
                break
        if state == "success":
            return state
        if state == "failed":
            raise SystemExit(f"DAG {dag_id} run {run_id} failed")
        time.sleep(5)
        print(".", end="", flush=True)
    raise SystemExit(f"timeout waiting for {dag_id} / {run_id}")


def trigger_once(container: str, dag_id: str, timeout: int) -> dict:
    before_mtime = CAP_JSON.stat().st_mtime if CAP_JSON.exists() else 0.0
    raw = airflow_cli(container, "dags", "trigger", dag_id, "--output", "json")
    run_id = parse_run_id(raw)
    print(f"\n  run_id={run_id}", flush=True)
    wait_for_run(container, dag_id, run_id, timeout)
    # Wait until the save_results task rewrites the JSON.
    for _ in range(60):
        if CAP_JSON.exists() and CAP_JSON.stat().st_mtime > before_mtime:
            break
        time.sleep(1)
    else:
        raise SystemExit(f"results file not updated: {CAP_JSON}")
    return json.loads(CAP_JSON.read_text())


def summarize(runs: list[dict]) -> dict:
    measured = [r for r in runs if not r.get("warmup")]
    n = len(measured)
    paths: dict[str, dict] = {}
    for key in TIMED_KEYS:
        vals = [
            r["payload"][key]["duration_seconds"]
            for r in measured
            if key in r["payload"] and "duration_seconds" in r["payload"][key]
        ]
        if not vals:
            continue
        med = statistics.median(vals)
        paths[key] = {
            "n": len(vals),
            "median_seconds": round(med, 3),
            "min_seconds": round(min(vals), 3),
            "max_seconds": round(max(vals), 3),
            "mean_seconds": round(statistics.mean(vals), 3),
            "stdev_seconds": round(statistics.stdev(vals), 3) if len(vals) > 1 else 0.0,
            "samples": vals,
        }

    libpq = paths.get("stock_generic_transfer_libpq", {}).get("median_seconds")
    adbc = paths.get("stock_generic_transfer_adbc", {}).get("median_seconds")
    odbc = paths.get("stock_generic_transfer_odbc", {}).get("median_seconds")
    columnar = paths.get(
        "capability_generic_transfer_adbc_columnar", {}
    ).get("median_seconds")
    copy = paths.get("postgres_copy_transfer", {}).get("median_seconds")

    stock = {
        k: v
        for k, v in (("libpq", libpq), ("adbc", adbc), ("odbc", odbc))
        if v is not None
    }
    best_name = min(stock, key=stock.get) if stock else None
    best = stock.get(best_name) if best_name else None

    headline = {}
    if best is not None and columnar:
        headline["best_stock_baseline"] = best_name
        headline["best_stock_median_seconds"] = best
        headline["columnar_median_seconds"] = columnar
        headline["speedup_columnar_vs_best_stock"] = round(best / columnar, 2)
    if libpq and columnar:
        headline["speedup_columnar_vs_libpq"] = round(libpq / columnar, 2)
    if adbc and columnar:
        headline["speedup_columnar_vs_adbc"] = round(adbc / columnar, 2)
    if best is not None and copy:
        headline["speedup_copy_vs_best_stock"] = round(best / copy, 2)

    row_count = measured[0]["payload"].get("row_count") if measured else None
    return {
        "benchmark": "bench_capability_transfer_summary",
        "row_count": row_count,
        "warmup_runs": sum(1 for r in runs if r.get("warmup")),
        "measured_runs": n,
        "paths": paths,
        "headline": headline,
        "hardware_note": "see BENCHMARK.md for host/CPU/RAM recorded with this session",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warmup", type=int, default=int(os.environ.get("BENCH_WARMUP", "1")))
    parser.add_argument("--repeats", type=int, default=int(os.environ.get("BENCH_REPEATS", "5")))
    parser.add_argument(
        "--timeout",
        type=int,
        default=int(os.environ.get("BENCH_DAG_TIMEOUT_SEC", "3600")),
    )
    parser.add_argument("--dag-id", default="bench_capability_transfer")
    args = parser.parse_args()

    if args.repeats < 1:
        raise SystemExit("--repeats must be >= 1")

    container = _compose_ps_q("airflow-apiserver")
    airflow_cli(container, "dags", "unpause", args.dag_id)

    RESULTS.mkdir(parents=True, exist_ok=True)
    if RAW_JSONL.exists():
        RAW_JSONL.unlink()

    runs: list[dict] = []
    total = args.warmup + args.repeats
    for i in range(total):
        warmup = i < args.warmup
        label = "warmup" if warmup else f"measured {i - args.warmup + 1}/{args.repeats}"
        print(f"=== {label} ===", flush=True)
        payload = trigger_once(container, args.dag_id, args.timeout)
        entry = {
            "warmup": warmup,
            "index": i,
            "payload": payload,
            "captured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        runs.append(entry)
        with RAW_JSONL.open("a") as fh:
            fh.write(json.dumps(entry) + "\n")
        print(" ok", flush=True)

    summary = summarize(runs)
    SUMMARY_JSON.write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    print(f"\nWrote {RAW_JSONL}")
    print(f"Wrote {SUMMARY_JSON}")


if __name__ == "__main__":
    main()
