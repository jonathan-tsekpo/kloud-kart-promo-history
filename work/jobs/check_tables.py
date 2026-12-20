"""
Read-only evidence about the curated tables (writes no table; the counts for the columns
added by the mid-lab change are also saved in the run summary).

1. Mixed layouts: data files per partition layout (spec id) for events and order_lines.
2. Mid-lab change: how many rows have category / correction reason filled.
3. Finance's corrections, before and after, from the table's own history (time travel):
   for each snapshot of order_lines, the discount and delivered net revenue of the
   corrected lines. This is the "show the auditor the numbers before and after" view.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/check_tables.py --copy history
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def show(df, n=60):
    rows = df.limit(n + 1).collect()
    print("  " + " | ".join(df.columns))
    for r in rows[:n]:
        print("  " + " | ".join("null" if v is None else str(v) for v in r))
    if len(rows) > n:
        print(f"  ... more than {n} rows")


def main(spark, args, log):
    for t in (K.T_EVENTS, K.T_ORDER_LINES):
        print(f"\n== {t}: data files per partition layout (0 = month, 1 = day)")
        show(
            spark.sql(
                f"SELECT spec_id, count(*) AS files, round(sum(file_size_in_bytes)/1e6, 1) AS mb, "
                f"sum(record_count) AS rows FROM {t}.files GROUP BY spec_id ORDER BY spec_id"
            )
        )

    for t, ts in ((K.T_EVENTS, "event_ts"), (K.T_ORDER_LINES, "order_ts")):
        print(f"\n== {t}: category filled, last 6 months and everything older")
        filled = (
            spark.table(t)
            .withColumn(
                "m",
                F.when(
                    F.col(ts) >= F.lit("2026-04-01").cast("timestamp"), F.date_format(ts, "yyyy-MM")
                ).otherwise("older"),
            )
            .groupBy("m")
            .agg(
                F.count("*").alias("rows"),
                F.sum(F.when(F.col("category").isNotNull(), 1).otherwise(0)).alias("with_category"),
            )
            .orderBy("m")
        )
        show(filled)
        types = {f.name: f.dataType.simpleString() for f in spark.table(t).schema.fields}
        log.step(
            f"{t.split('.')[-1]} new columns checked",
            column_types={
                c: types[c] for c in ("category", "correction_reason", "correction_raised_on") if c in types
            },
            category_filled_by_month=[
                {"month": r["m"], "rows": r["rows"], "with_category": r["with_category"]}
                for r in filled.collect()
            ],
        )

    ol = spark.table(K.T_ORDER_LINES)
    reason_set = F.col("correction_reason").isNotNull()
    date_set = F.col("correction_raised_on").isNotNull()
    cc = ol.agg(
        F.sum(F.when(reason_set, 1).otherwise(0)).alias("with_reason"),
        F.sum(F.when(date_set, 1).otherwise(0)).alias("with_raised_on"),
        F.sum(F.when(reason_set != date_set, 1).otherwise(0)).alias("reason_without_date_or_back"),
    ).first()
    log.step(
        "correction columns checked",
        lines_with_reason=cc["with_reason"],
        lines_with_raised_on=cc["with_raised_on"],
        reason_and_date_disagree=cc["reason_without_date_or_back"],
    )
    print("\n== order_lines: corrected lines that say why")
    show(
        ol.filter(F.col("correction_reason").isNotNull())
        .groupBy("correction_reason", "correction_raised_on")
        .count()
    )

    # ---- before / after the corrections, from the table history
    keys = ol.filter(F.col("correction_reason").isNotNull()).select("order_id", "line_no").cache()
    n_keys = keys.count()
    print(f"\n== Corrected lines ({n_keys:,}) at each snapshot of order_lines (time travel)")
    snaps = spark.sql(
        f"SELECT snapshot_id, committed_at, operation FROM {K.T_ORDER_LINES}.snapshots ORDER BY committed_at"
    ).collect()
    print("  committed_at | snapshot_id | operation | lines_found | discount_ghs | delivered_net_revenue_ghs")
    print("  (snapshots before the first history load hold dev data, so few or no lines are found)")
    for s in snaps:
        try:
            # time travel: the table exactly as it was at that snapshot
            past = spark.sql(
                f"SELECT order_id, line_no, discount_ghs, net_ghs, is_sale "
                f"FROM {K.T_ORDER_LINES} VERSION AS OF {s['snapshot_id']}"
            )
            v = (
                past.join(keys, ["order_id", "line_no"], "left_semi")
                .agg(
                    F.count("*").alias("n"),
                    F.sum("discount_ghs").alias("d"),
                    F.sum(F.when(F.col("is_sale"), F.col("net_ghs"))).alias("r"),
                )
                .first()
            )
            print(
                f"  {s['committed_at']} | {s['snapshot_id']} | {s['operation']} | "
                f"{v['n']} | {v['d']} | {v['r']}"
            )
        except Exception as e:  # an expired snapshot: say so, keep going
            msg = str(e).splitlines()[0][:120]
            print(f"  {s['committed_at']} | {s['snapshot_id']} | {s['operation']} | not readable: {msg}")
    print(
        "\nTo show one past version yourself:\n"
        f"  SELECT ... FROM {K.T_ORDER_LINES} VERSION AS OF <snapshot_id>"
    )


if __name__ == "__main__":
    K.run_job("check_tables", main)
