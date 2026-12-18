"""
Where did the time go? Stage-by-stage evidence from the Spark history server
(the brief accepts Spark UI / history-server evidence for any "why it is slow" claim).

Start the history server once:   docker compose --profile history up -d spark-history
Then, for the most recent run of an application name:
    docker compose exec spark python /home/jovyan/work/jobs/stage_report.py kk_spark_promo_from_raw_history_all
Or list what the history server knows:
    docker compose exec spark python /home/jovyan/work/jobs/stage_report.py --list

Prints the slowest stages with: wall time, tasks, input read, shuffle written/read,
spill to memory/disk, and task-time median / p95 / max (max far above median = skew).
Also saves the report to work/measure/stages_<app id>.txt.
"""

import argparse
import datetime as dt
import json
import os
import time
import urllib.error
import urllib.request

API = "http://spark-history:18080/api/v1"
OUT_DIR = "/home/jovyan/work/measure"


def get(path, wait_s=120):
    """GET from the history server, retrying while it is still starting (connection refused)."""
    deadline = time.time() + wait_s
    while True:
        try:
            with urllib.request.urlopen(f"{API}{path}", timeout=60) as r:
                return json.load(r)
        except urllib.error.URLError as e:
            if time.time() > deadline:
                raise SystemExit(
                    f"History server not answering at {API} after {wait_s} s ({e.reason}). "
                    "Is it running? docker compose --profile history up -d spark-history"
                )
            print("  history server not ready yet, retrying in 5 s ...", flush=True)
            time.sleep(5)


def ts(s):
    """'2026-12-16T12:11:31.123GMT' -> datetime"""
    return dt.datetime.strptime(s.replace("GMT", ""), "%Y-%m-%dT%H:%M:%S.%f") if s else None


def mb(x):
    return f"{(x or 0) / 1e6:,.1f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("app_name", nargs="?", help="application name, e.g. kk_spark_promo_from_raw_history_all")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--top", type=int, default=12)
    ap.add_argument("--app-id", help="a specific application id instead of the most recent by name")
    a = ap.parse_args()

    apps = get("/applications?status=completed")
    # the server loads event logs in the background: wait (up to 3 min) for the one asked for
    deadline = time.time() + 180
    while (
        a.app_name
        and not a.list
        and not any(x["name"] == a.app_name for x in apps)
        and time.time() < deadline
    ):
        print(
            f"  {a.app_name} not loaded yet ({len(apps)} applications so far), retrying in 10 s ...",
            flush=True,
        )
        time.sleep(10)
        apps = get("/applications?status=completed")
    if a.list or not (a.app_name or a.app_id):
        for x in apps[:30]:
            att = x["attempts"][0]
            print(f"{x['id']:28} {x['name']:45} {att['startTime'][:19]}  {att['duration'] / 1000:8.1f} s")
        return
    if a.app_id:
        app = next(x for x in apps if x["id"] == a.app_id)
    else:
        matches = [x for x in apps if x["name"] == a.app_name]
        if not matches:
            raise SystemExit(f"No completed application named {a.app_name!r}. Use --list.")
        app = max(matches, key=lambda x: x["attempts"][0]["startTime"])
    att = app["attempts"][0]
    stages = get(f"/applications/{app['id']}/stages")
    rows = []
    for s in stages:
        if s.get("status") != "COMPLETE":
            continue
        start, end = ts(s.get("submissionTime")), ts(s.get("completionTime"))
        wall = (end - start).total_seconds() if start and end else 0
        try:
            q = get(
                f"/applications/{app['id']}/stages/{s['stageId']}/{s['attemptId']}"
                f"/taskSummary?quantiles=0.5,0.95,1.0"
            )
            run = q.get("executorRunTime", [0, 0, 0])
        except Exception:  # noqa: BLE001
            run = [0, 0, 0]
        rows.append((wall, s, run))
    rows.sort(key=lambda r: r[0], reverse=True)

    lines = [
        f"Application {app['id']}  {app['name']}  started {att['startTime'][:19]}  "
        f"total {att['duration'] / 1000:.1f} s  ({len(rows)} completed stages)",
        "",
        f"{'stage':>6} {'wall s':>8} {'tasks':>6} {'input MB':>10} {'shuf wr MB':>11} {'shuf rd MB':>11} "
        f"{'spill mem MB':>13} {'spill disk MB':>14} {'task p50 s':>10} {'p95 s':>7} {'max s':>7}  name",
    ]
    for wall, s, run in rows[: a.top]:
        lines.append(
            f"{s['stageId']:>6} {wall:>8.1f} {s['numTasks']:>6} {mb(s.get('inputBytes')):>10} "
            f"{mb(s.get('shuffleWriteBytes')):>11} {mb(s.get('shuffleReadBytes')):>11} "
            f"{mb(s.get('memoryBytesSpilled')):>13} {mb(s.get('diskBytesSpilled')):>14} "
            f"{run[0] / 1000:>10.2f} {run[1] / 1000:>7.2f} {run[2] / 1000:>7.2f}  {s['name'][:70]}"
        )
    tot = lambda k: sum((r[1].get(k) or 0) for r in rows)  # noqa: E731
    lines += [
        "",
        f"All stages: input {mb(tot('inputBytes'))} MB, shuffle written {mb(tot('shuffleWriteBytes'))} MB, "
        f"spilled {mb(tot('memoryBytesSpilled'))} MB (memory) / {mb(tot('diskBytesSpilled'))} MB (disk), "
        f"tasks {sum(r[1]['numTasks'] for r in rows):,}",
        "Wall times of stages can overlap; task max far above p50 means uneven work (skew).",
    ]
    text = "\n".join(lines)
    print(text)
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(f"{OUT_DIR}/stages_{app['id']}.txt", "w") as fh:
        fh.write(text + "\n")
    print(f"\nSaved to {OUT_DIR}/stages_{app['id']}.txt")


if __name__ == "__main__":
    main()
