"""
Does a one-month rerun give the same rows as the full rebuild, row by row, and leave
every other month untouched? (rubric: "month rerun = full rebuild"; brief: "a command
that reprocesses a single month on its own")

Uses the tables' own history (time travel), so nothing is copied:
  1. mark     records the current version (snapshot) of events, order_lines and
              promo_performance, and checks in work/runs/ that nothing has rerun that
              month since the last full rebuild (so "before" = what the full rebuild wrote)
  2. you run  run_all.py --month <month>
  3. compare  for each table, the month's rows BEFORE vs AFTER, row by row (EXCEPT ALL both
              ways: rows only before, rows only after; 0 and 0 = identical, duplicates
              included), and every other month by count + checksum
              promo_performance: the whole 74-row table, decimals as stored and ratios
              rounded to 6 places (a sum of fractions can differ in the last digit
              when Spark adds the same numbers in a different order)

    docker compose exec spark spark-submit /home/jovyan/work/jobs/month_rerun_check.py mark --month 2026-03
    docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2026-03
    docker compose exec spark spark-submit /home/jovyan/work/jobs/month_rerun_check.py compare --month 2026-03

Read-only. Output: work/measure/month_rerun_check_<month>_<time>.txt
"""

import argparse
import datetime as dt
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

OUT_DIR = "/home/jovyan/work/measure"
FACTS = {K.T_EVENTS: "event_ts", K.T_ORDER_LINES: "order_ts"}  # the column each loader's month uses


def mark_path(month):
    return f"{OUT_DIR}/month_rerun_mark_{month}.json"


def run_history(month):
    """Last successful full rebuild of this namespace, and any run of this month after it."""
    runs = []
    for f in sorted(glob.glob(f"{K.RUNS_DIR}/*.json")):
        try:
            d = json.load(open(f))
        except (OSError, ValueError):
            continue
        if d.get("namespace", "lake.kk") != K.NS or d.get("copy") != "history":
            continue
        runs.append((d["started_utc"], d["job"], d["scope"], d["status"], os.path.basename(f)))
    full = [r for r in runs if r[1] == "run_all" and r[2] == "all" and r[3] == "ok"]
    if not full:
        return None, []
    last_full = full[-1]
    since = [r for r in runs if r[0] > last_full[0] and r[2] == month]
    return last_full, since


def checksum(df):
    r = df.agg(
        F.count(F.lit(1)).alias("n"), F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)")).alias("h")
    ).first()
    return r["n"], r["h"]


def rounded(df):
    return df.select(
        [
            F.round(F.col(f.name), 6).alias(f.name)
            if isinstance(f.dataType, (T.DoubleType, T.FloatType))
            else F.col(f.name)
            for f in df.schema.fields
        ]
    )


def at(spark, table, snap):
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF {snap}")


def cmd_mark(spark, a):
    last_full, since = run_history(a.month)
    if last_full is None:
        raise K.PipelineStop("no successful full rebuild found in work/runs/")
    if since:
        raise K.PipelineStop(
            f"{a.month} was rerun after the last full rebuild ({since[-1][4]}), so its "
            f"current rows are not the full rebuild's. Pick another month or rebuild first."
        )
    mark = {
        "month": a.month,
        "marked_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "last_full_rebuild": last_full[4],
        "snapshots": {},
    }
    for t in list(FACTS) + [K.T_PROMO_PERF]:
        snap, op, _ = K.last_snapshot(spark, t)
        mark["snapshots"][t] = snap
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(mark_path(a.month), "w") as fh:
        json.dump(mark, fh, indent=2)
    print(json.dumps(mark, indent=2))
    print(
        f"\nMarked. Now run:  spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month {a.month}"
    )


def cmd_compare(spark, a):
    try:
        mark = json.load(open(mark_path(a.month)))
    except OSError:
        raise K.PipelineStop(f"no mark for {a.month}: run 'mark --month {a.month}' before the rerun")
    _, since = run_history(a.month)
    s, e = K.month_bounds(a.month)
    lines = [
        f"Month rerun check {a.month}  {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC",
        f"before = versions marked {mark['marked_utc'][:19]} UTC; last full rebuild before that: "
        f"{mark['last_full_rebuild']}",
        f"runs of {a.month} since the full rebuild: " + (", ".join(r[4] for r in since) or "none"),
        "",
    ]
    ok = True
    for t, ts in FACTS.items():
        before_id = mark["snapshots"][t]
        after_id, op, _ = K.last_snapshot(spark, t)
        before, after = at(spark, t, before_id), at(spark, t, after_id)
        in_m = K.ts_range(ts, s, e)
        b_in, a_in = before.filter(in_m), after.filter(in_m)
        only_before = b_in.exceptAll(a_in).count()
        only_after = a_in.exceptAll(b_in).count()
        out_b = checksum(before.filter(~in_m | F.col(ts).isNull()))
        out_a = checksum(after.filter(~in_m | F.col(ts).isNull()))
        n_b, n_a = b_in.count(), a_in.count()
        same_in = only_before == 0 and only_after == 0 and n_b == n_a
        same_out = out_b == out_a
        ok = ok and same_in and same_out and before_id != after_id
        lines += [
            f"{t}  (snapshot {before_id} -> {after_id}, rewritten: {before_id != after_id})",
            f"  {a.month}: rows before {n_b:,}, after {n_a:,}; only before {only_before:,}, "
            f"only after {only_after:,} -> identical: {same_in}",
            f"  every other month: before {out_b[0]:,} rows, after {out_a[0]:,} rows, "
            f"checksum equal: {out_b[1] == out_a[1]} -> untouched: {same_out}",
            "",
        ]

    t = K.T_PROMO_PERF
    before_id = mark["snapshots"][t]
    after_id, _, _ = K.last_snapshot(spark, t)
    b, a_ = rounded(at(spark, t, before_id)), rounded(at(spark, t, after_id))
    only_before, only_after = b.exceptAll(a_).count(), a_.exceptAll(b).count()
    same = only_before == 0 and only_after == 0
    ok = ok and same
    lines += [
        f"{t}  (snapshot {before_id} -> {after_id}, rewritten: {before_id != after_id})",
        f"  rows before {b.count()}, after {a_.count()}; only before {only_before}, "
        f"only after {only_after} -> identical: {same}",
        "",
        f"RESULT: month rerun gives the same rows as the full rebuild and leaves the rest untouched: {ok}",
    ]

    os.makedirs(OUT_DIR, exist_ok=True)
    path = f"{OUT_DIR}/month_rerun_check_{a.month}_{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}.txt"
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nwritten: {path}")


def main():
    p = argparse.ArgumentParser(description="month rerun = full rebuild, checked row by row")
    p.add_argument("action", choices=["mark", "compare"])
    p.add_argument("--month", required=True, help="YYYY-MM")
    a = p.parse_args()
    dt.datetime.strptime(a.month, "%Y-%m")
    spark = K.get_spark(f"kk_month_rerun_check_{a.action}_{a.month}")
    try:
        (cmd_mark if a.action == "mark" else cmd_compare)(spark, a)
    except K.PipelineStop as err:
        print(f"\nSTOPPED: {err}\n", file=sys.stderr)
        spark.stop()
        sys.exit(2)
    spark.stop()


if __name__ == "__main__":
    main()
