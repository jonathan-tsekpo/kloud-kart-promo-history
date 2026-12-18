"""
Reconcile every raw row to the curated tables, with the reason for every row
that does not make it through. Appends to lake.kk.reconciliation and prints a
markdown table for data_findings.md.

A stage that does not add up (curated rows differ from what the rules leave)
STOPS the job: an unexplained delta is a finding, not rounding.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/reconcile.py --copy dev
    docker compose exec spark spark-submit /home/jovyan/work/jobs/reconcile.py --copy dev --month 2025-11
    add --deep to also compare key by key (left anti-joins both ways)
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import apply_corrections  # noqa: E402
import kk_common as K  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def stages(source, rows):
    """[(stage, rows, reason)] -> rows with deltas."""
    out, prev = [], None
    for i, (stage, n, reason) in enumerate(rows, 1):
        out.append((source, i, stage, int(n), None if prev is None else int(n) - prev, reason))
        prev = int(n)
    return out


def anti(a, b, keys):
    return a.join(b, keys, "left_anti").count(), b.join(a, keys, "left_anti").count()


def main(spark, args, log):
    root = K.data_root(args)
    scope = args.month
    s, e = K.month_bounds(scope) if scope else (K.WINDOW_START, K.WINDOW_END_EXCL)
    result, problems = [], []

    # ---------------- order lines
    # Same order time the loader files lines by: app orders with the clock fix (F-02).
    # Without it a month run counts app orders near the month's edges in the wrong month.
    raw_o = (
        K.read_order_lines(spark, root)
        .withColumn("order_ts", F.col("order_ts").cast("timestamp"))
        .withColumn("order_ts", K.app_clock_fixed())
    )
    if scope:
        raw_o = raw_o.filter(K.ts_range("order_ts", s, e))
    n_raw = raw_o.count()
    n_keys = raw_o.select("order_id", "line_no").distinct().count()
    n_win = (
        raw_o.filter(K.ts_range("order_ts", K.WINDOW_START, K.WINDOW_END_EXCL))
        .select("order_id", "line_no")
        .distinct()
        .count()
    )
    cur_o = spark.table(K.T_ORDER_LINES)
    if scope:
        cur_o = cur_o.filter(K.ts_range("order_ts", s, e))
    n_cur = cur_o.count()
    result += stages(
        "order_lines",
        [
            (
                "raw order lines",
                n_raw,
                "all export files" + (f", order time in {scope} (app clock fixed, F-02)" if scope else ""),
            ),
            ("latest export of each line", n_keys, "earlier copies superseded by a later export (F-03)"),
            ("inside history window", n_win, "order time outside 2024-10-01..2026-09-30"),
            ("curated order_lines", n_cur, "must equal the line above"),
        ],
    )
    if n_cur != n_win:
        problems.append(f"order_lines: curated {n_cur} != expected {n_win}")
    log.step("order lines reconciled", raw=n_raw, curated=n_cur)

    # ---------------- events
    raw_e = K.read_events(spark, root, scope)
    if scope:
        raw_e = raw_e.filter(K.ts_range("event_ts", s, e))
    per_id = raw_e.groupBy("event_id").agg(F.count("*").alias("n"), F.min("event_ts").alias("ts"))
    agg = per_id.agg(
        F.sum("n").alias("raw"),
        F.count("*").alias("ids"),
        F.sum(F.when(K.ts_range("ts", K.WINDOW_START, K.WINDOW_END_EXCL), 1).otherwise(0)).alias("in_window"),
    ).first()
    cur_e = spark.table(K.T_EVENTS)
    if scope:
        cur_e = cur_e.filter(K.ts_range("event_ts", s, e))
    n_cur_e = cur_e.count()
    result += stages(
        "events",
        [
            (
                "raw events",
                agg["raw"],
                "all clickstream files" + (f", event time in {scope}" if scope else ""),
            ),
            ("one copy per event_id", agg["ids"], "identical copies delivered twice (F-05)"),
            ("inside history window", agg["in_window"], "event time outside 2024-10-01..2026-09-30 (F-16)"),
            ("curated events", n_cur_e, "must equal the line above"),
        ],
    )
    if n_cur_e != agg["in_window"]:
        problems.append(f"events: curated {n_cur_e} != expected {agg['in_window']}")
    log.step("events reconciled", raw=agg["raw"], curated=n_cur_e)

    # ---------------- corrections (always the whole list)
    usable, quarantine, c = apply_corrections.prepare(spark, root, spark.table(K.T_ORDER_LINES))
    applied = (
        usable.join(spark.table(K.T_ORDER_LINES), ["order_id", "line_no"])
        .filter(F.col("discount_ghs") == F.col("correct_discount_ghs"))
        .count()
    )
    n_file = c["rows_in_file"]
    n_keys_c = n_file - c["repeated_rows_collapsed"]
    rows = [
        ("correction rows in file", n_file, "Finance's list"),
        ("distinct lines", n_keys_c, "identical rows listed twice (F-15)"),
    ]
    left = n_keys_c
    for k, v in c.items():
        if k.startswith("quarantined: "):
            left -= v
            rows.append((f"after quarantine: {k[13:]}", left, f"{k[13:]} (F-14)"))
    rows.append(("applied to order_lines", applied, "must equal the line above"))
    result += stages("corrections", rows)
    if applied != c["usable_lines"]:
        problems.append(f"corrections: applied {applied} != usable {c['usable_lines']}")
    log.step("corrections reconciled", applied=applied, quarantined=c["quarantined_total"])

    # ---------------- optional key-by-key check
    if args.deep:
        exp_o = K.clean_order_lines(K.read_order_lines(spark, root))
        if scope:
            exp_o = exp_o.filter(K.ts_range("order_ts", s, e))
        miss, extra = anti(
            exp_o.select("order_id", "line_no"), cur_o.select("order_id", "line_no"), ["order_id", "line_no"]
        )
        log.step("deep order_lines", missing_from_curated=miss, unexpected_in_curated=extra)
        exp_e = K.clean_events(K.read_events(spark, root, scope), scope).select("event_id")
        miss_e, extra_e = anti(exp_e, cur_e.select("event_id"), ["event_id"])
        log.step("deep events", missing_from_curated=miss_e, unexpected_in_curated=extra_e)
        if miss or extra or miss_e or extra_e:
            problems.append("deep check found missing or unexpected keys")

    # ---------------- write + print
    run = log.doc["started_utc"]
    df = spark.createDataFrame(
        [(run, args.copy, scope or "all", *r) for r in result],
        "run_started_utc string, copy string, scope string, source string, stage_no int, "
        "stage string, rows bigint, delta bigint, reason string",
    )
    df.writeTo(K.T_RECON).append()
    print("\n| Stage | Rows | Delta | Reason |\n|---|---|---|---|")
    for src, _, stage, n, d, reason in result:
        print(f"| {src}: {stage} | {n:,} | {'' if d is None else f'{d:+,}'} | {reason} |")
    print()
    if problems:
        raise K.PipelineStop("Reconciliation does not add up: " + "; ".join(problems))


if __name__ == "__main__":
    K.run_job("reconcile", main)
