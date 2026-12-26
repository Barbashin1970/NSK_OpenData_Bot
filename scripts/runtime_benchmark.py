"""Measure a real HTTP process against a disposable data directory.

Example: python3 scripts/runtime_benchmark.py --mode DEMO --warm-data --requests 50 --idle-seconds 60
Only source, configuration, cache.db files and non-secret runtime rules are copied.
"""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


def _cpu_seconds(value: str) -> float:
    parts = value.split(":")
    seconds = float(parts[-1]) + int(parts[-2]) * 60
    return seconds + (int(parts[-3]) * 3600 if len(parts) == 3 else 0)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("LIVE", "DEMO"), default="DEMO")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--requests", type=int, default=30)
    parser.add_argument("--idle-seconds", type=int, default=60)
    parser.add_argument("--warm-data", action="store_true")
    parser.add_argument("--suite", choices=("basic", "full"), default="full")
    parser.add_argument("--critical-update", action="store_true")
    args = parser.parse_args()

    root = Path(__file__).resolve().parent.parent
    sandbox = Path(tempfile.mkdtemp(prefix=f"runtime-{args.mode.lower()}-", dir=root / ".pytest_cache"))
    shutil.copytree(root / "src", sandbox / "src")
    shutil.copytree(root / "config", sandbox / "config")
    (sandbox / "data").mkdir()
    if args.warm_data:
        for db_path in (root / "data" / "cities").glob("*/cache.db"):
            target = sandbox / "data" / "cities" / db_path.parent.name / "cache.db"
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(db_path, target)
        for name in ("rules", "vocabulary.yaml"):
            source = root / "data" / name
            if source.is_dir():
                shutil.copytree(source, sandbox / "data" / name)
            elif source.exists():
                shutil.copy2(source, sandbox / "data" / name)

    env = {
        **os.environ,
        "PYTHONPATH": str(sandbox),
        "APP_MODE": args.mode,
        "GITHUB_PAGES_TOKEN": "",
        "TWOGIS_API_KEY": "",
        "CITYAIR_API_KEY": "",
    }
    log_path = sandbox / "server.log"
    process = None
    result = {
        "mode": args.mode,
        "suite": args.suite,
        "python": sys.version.split()[0],
        "duckdb": importlib.metadata.version("duckdb"),
        "samples": [],
        "calls": [],
    }

    def sample(label: str) -> None:
        output = subprocess.check_output(
            ["ps", "-o", "rss=,time=", "-p", str(process.pid)], text=True
        ).split()
        result["samples"].append({
            "label": label,
            "elapsed_seconds": round(time.monotonic() - started, 2),
            "rss_mb": round(int(output[0]) / 1024, 1),
            "cpu_seconds": round(_cpu_seconds(output[1]), 2),
        })

    def call(path: str) -> dict:
        call_started = time.monotonic()
        try:
            request = urllib.request.Request(
                f"http://127.0.0.1:{args.port}{path}",
                method="POST" if path.startswith("/critical/update") else "GET",
            )
            with urllib.request.urlopen(request, timeout=90) as response:
                body = response.read()
                call_result = {
                    "path": path,
                    "status": response.status,
                    "seconds": round(time.monotonic() - call_started, 3),
                    "bytes": len(body),
                }
                if path.startswith("/critical/update"):
                    call_result["response"] = json.loads(body)
                return call_result
        except Exception as exc:
            return {
                "path": path,
                "error": f"{type(exc).__name__}: {exc}",
                "seconds": round(time.monotonic() - call_started, 3),
            }

    started = time.monotonic()
    try:
        with log_path.open("w", encoding="utf-8") as log_file:
            process = subprocess.Popen(
                [
                    sys.executable, "-m", "uvicorn", "src.api:app",
                    "--host", "127.0.0.1", "--port", str(args.port),
                    "--log-level", "warning",
                ],
                cwd=sandbox,
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )
            while True:
                if process.poll() is not None:
                    raise RuntimeError(f"HTTP process exited: {process.returncode}")
                first = call("/api/version")
                if first.get("status") == 200:
                    result["cold_start_seconds"] = round(time.monotonic() - started, 3)
                    result["calls"].append(first)
                    break
                if time.monotonic() - started > 60:
                    raise RuntimeError("Cold start timeout")
                time.sleep(0.1)
            sample("http_ready")

            paths = [
                "/topics",
                "/ask?" + urllib.parse.urlencode({"q": "сколько школ"}),
                "/ecology/history?days=30",
                "/power/history?days=30",
                "/transit/districts",
                "/traffic-index",
            ]
            if args.suite == "basic":
                paths = paths[:3]
            for path in paths:
                result["calls"].append(call(path))
                sample("first_" + path.split("?")[0])

            if args.critical_update:
                result["calls"].append(call("/critical/update"))
                sample("critical_update")

            sample("load_start")
            for iteration in range(1, args.requests + 1):
                response = call(paths[1])
                if iteration == 1 or iteration % 10 == 0 or iteration == args.requests:
                    result["calls"].append({"iteration": iteration, **response})
                    sample(f"load_{iteration}")
            sample("load_end")

            elapsed = 0
            while elapsed < args.idle_seconds:
                delay = min(15, args.idle_seconds - elapsed)
                time.sleep(delay)
                elapsed += delay
                sample(f"idle_{elapsed}")
            result["final_calls"] = [call("/topics"), call("/api/version")]
            sample("final")
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        result["server_log_tail"] = log_path.read_text(encoding="utf-8").splitlines()[-40:]
        print(json.dumps(result, ensure_ascii=False, indent=2))
        shutil.rmtree(sandbox)


if __name__ == "__main__":
    main()
