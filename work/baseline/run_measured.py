"""
Run Adwoa's Pandas script (unchanged) inside the 2 CPU / 2 GB "laptop" container and
record what the measurement report needs: wall time, exit code, peak memory, and
whether it was killed for memory. Appends one row to work/baseline/runs.csv.

From the repository root (PowerShell):
    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/baseline/run_measured.py dev
    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/baseline/run_measured.py history
    ... run_measured.py history --job duckdb      # the DuckDB alternative instead of Adwoa's script
Results: work/baseline/runs.csv (Adwoa's script) and work/baseline/runs_duckdb.csv (DuckDB).

Peak memory, two independent readings:
- process_peak_mib: the script's own peak resident memory, from the operating system
  (getrusage of the child process). Always available.
- container_peak_mib: the container's high-water mark from its cgroup (memory.peak),
  everything in the container. Only on cgroup v2 kernels; "n/a" otherwise.
"""

import argparse
import csv
import datetime as dt
import glob
import os
import resource
import subprocess
import sys
import time

ap = argparse.ArgumentParser()
ap.add_argument("dataset")
ap.add_argument("--job", choices=["analyst", "duckdb"], default="analyst")
ARGS = ap.parse_args()
DATASET = ARGS.dataset
DATA = f"/home/jovyan/data/{DATASET}"
OUT_DIR = "/home/jovyan/work/baseline"
SCRIPT = "/home/jovyan/baseline/analyst_promo_report.py"
CG = "/sys/fs/cgroup"


def read(path):
    try:
        return open(path).read().strip()
    except OSError:
        return None


def oom_kills():
    ev = read(f"{CG}/memory.events") or ""
    for line in ev.splitlines():
        if line.startswith("oom_kill "):
            return int(line.split()[1])
    return 0


os.makedirs(OUT_DIR, exist_ok=True)
files = len(glob.glob(f"{DATA}/clickstream/**/*.parquet", recursive=True))
limit = read(f"{CG}/memory.max") or "n/a"
print(
    f"job={ARGS.job} dataset={DATASET} clickstream_files={files} memory_limit={limit} cpus={os.cpu_count()}",
    flush=True,
)

ooms_before = oom_kills()
started = dt.datetime.now(dt.timezone.utc)
t0 = time.perf_counter()
if ARGS.job == "analyst":
    cmd = [sys.executable, SCRIPT, "--data", DATA, "--out", f"{OUT_DIR}/baseline_report_{DATASET}.csv"]
else:
    cmd = [sys.executable, f"{OUT_DIR}/duckdb_promo.py", DATASET]
rc = subprocess.run(cmd).returncode
secs = round(time.perf_counter() - t0, 1)

process_peak_mib = round(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024)  # KiB -> MiB
cg_peak = read(f"{CG}/memory.peak")
container_peak_mib = round(int(cg_peak) / 1048576) if cg_peak else "n/a"
ooms = oom_kills() - ooms_before
if rc == 0:
    verdict = "finished"
elif rc in (-9, 137):
    verdict = "killed (SIGKILL): out of memory"
else:
    verdict = f"failed (exit {rc})"
if ooms > 0:
    verdict += f"; kernel OOM kills: {ooms}"

print(
    f"\nRESULT job={ARGS.job} dataset={DATASET} exit={rc} seconds={secs} process_peak_mib={process_peak_mib} "
    f"container_peak_mib={container_peak_mib} verdict={verdict}",
    flush=True,
)
runs_file = f"{OUT_DIR}/runs.csv" if ARGS.job == "analyst" else f"{OUT_DIR}/runs_duckdb.csv"
new = not os.path.exists(runs_file)
with open(runs_file, "a", newline="") as fh:
    w = csv.writer(fh)
    if new:
        w.writerow(
            [
                "utc_start",
                "dataset",
                "clickstream_files",
                "exit_code",
                "seconds",
                "process_peak_mib",
                "container_peak_mib",
                "memory_limit",
                "verdict",
            ]
        )
    w.writerow(
        [
            started.strftime("%Y-%m-%dT%H:%M:%SZ"),
            DATASET,
            files,
            rc,
            secs,
            process_peak_mib,
            container_peak_mib,
            limit,
            verdict,
        ]
    )
sys.exit(0 if rc == 0 else 1)
