"""
Apply Finance's correction list to lake.kk.order_lines with MERGE INTO.

Rules (data_findings F-04, F-14, F-15; mid-lab change: each corrected line also gets
correction_reason and correction_raised_on, so it says why):
- A correction REPLACES the line's discount (never adds to it), so applying the
  list twice changes nothing.
- Identical repeated rows count once. The same line with two DIFFERENT values
  is quarantined (we cannot know which is right).
- Rows that do not parse, do not match an order line, or would make the
  discount larger than the line's value are quarantined, not applied.
- If more than 1% of the list is quarantined, the run STOPS before changing
  anything (a broken list must fail loudly).
- The quarantine table always describes the whole list from the latest run.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/apply_corrections.py --copy dev
    docker compose exec spark spark-submit /home/jovyan/work/jobs/apply_corrections.py --copy dev --month 2026-03
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def prepare(spark, root, order_keys):
    """Return (usable corrections, quarantined rows, counts). order_keys: order_id, line_no, line_value_ghs."""
    path = f"{root}/corrections/finance_corrections.csv"
    K.check_csv_header(path, "corrections")
    raw = (
        spark.read.schema(K.CORR_CSV)
        .option("header", True)
        .option("columnNameOfCorruptRecord", "_corrupt")
        .csv(path)
        .cache()
    )
    total = raw.count()
    parsed = (
        raw.withColumn("line_no_i", F.expr("try_cast(line_no as int)"))
        .withColumn("disc", F.expr("try_cast(correct_discount_ghs as decimal(12,2))"))
        .withColumn("raised", F.expr("try_cast(raised_on as date)"))
    )
    unparsable = (
        F.col("_corrupt").isNotNull()
        | F.col("order_id").isNull()
        | F.col("line_no_i").isNull()
        | F.col("disc").isNull()
        | (F.col("disc") < 0)
        | F.col("raised").isNull()
    )
    q_parse = parsed.filter(unparsable).withColumn("quarantine_reason", F.lit("does not parse"))
    ok = parsed.filter(~unparsable)

    # identical repeats collapse; conflicting values for one line are quarantined
    per_key = ok.groupBy("order_id", "line_no_i").agg(
        F.count("*").alias("n_rows"),
        F.countDistinct("disc").alias("n_values"),
        F.first("disc").alias("disc"),
        F.first("reason").alias("reason"),
        F.first("raised").alias("raised"),
    )
    conflict_keys = per_key.filter("n_values > 1").select("order_id", "line_no_i")
    q_conflict = ok.join(conflict_keys, ["order_id", "line_no_i"], "left_semi").withColumn(
        "quarantine_reason", F.lit("same line, different values")
    )
    keys = per_key.filter("n_values = 1")
    repeated_rows = keys.agg(F.coalesce(F.sum(F.col("n_rows") - 1), F.lit(0))).first()[0]

    ok_keys = order_keys.select("order_id", F.col("line_no").alias("line_no_i"), "line_value_ghs")
    # small (one row per listed line); cached so the counts below do not re-read order_lines
    matched = keys.join(ok_keys, ["order_id", "line_no_i"], "left").cache()
    q_nomatch_keys = matched.filter(F.col("line_value_ghs").isNull()).select("order_id", "line_no_i")
    q_too_big_keys = matched.filter(F.col("disc") > F.col("line_value_ghs")).select("order_id", "line_no_i")
    q_nomatch = ok.join(q_nomatch_keys, ["order_id", "line_no_i"], "left_semi").withColumn(
        "quarantine_reason", F.lit("no matching order line")
    )
    q_too_big = ok.join(q_too_big_keys, ["order_id", "line_no_i"], "left_semi").withColumn(
        "quarantine_reason", F.lit("discount above line value")
    )
    usable = matched.filter(
        F.col("line_value_ghs").isNotNull() & (F.col("disc") <= F.col("line_value_ghs"))
    ).select(
        "order_id",
        F.col("line_no_i").alias("line_no"),
        F.col("disc").alias("correct_discount_ghs"),
        "reason",
        "raised",
    )

    cols = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on", "quarantine_reason"]
    quarantine = (
        q_parse.select(*cols)
        .unionByName(q_conflict.select(*cols))
        .unionByName(q_nomatch.select(*cols))
        .unionByName(q_too_big.select(*cols))
    )
    counts = {"rows_in_file": total, "repeated_rows_collapsed": int(repeated_rows)}
    # reasons are values, not keys, so every key in the run summary is snake_case
    reason_counts = quarantine.groupBy("quarantine_reason").count().collect()
    by_reason = sorted(
        ({"reason": r["quarantine_reason"], "rows": r["count"]} for r in reason_counts),
        key=lambda x: x["reason"],
    )
    counts["quarantined_by_reason"] = by_reason
    counts["quarantined_total"] = sum(x["rows"] for x in by_reason)
    counts["usable_lines"] = usable.count()
    return usable, quarantine, counts


def main(spark, args, log):
    root = K.data_root(args)
    lines = spark.table(K.T_ORDER_LINES)
    usable, quarantine, counts = prepare(spark, root, lines)
    pct = 100.0 * counts["quarantined_total"] / max(counts["rows_in_file"], 1)
    log.step("checked list", **counts, quarantined_pct=round(pct, 2))

    # the quarantine table always reflects the whole list, whatever the scope
    (
        quarantine.withColumn("run_started_utc", F.lit(log.doc["started_utc"]))
        .writeTo(K.T_QUARANTINE)
        .overwrite(F.lit(True))
    )

    if pct > args.max_unusable_pct:
        raise K.PipelineStop(
            f"{counts['quarantined_total']} of {counts['rows_in_file']} corrections ({pct:.2f}%) "
            f"cannot be applied; the limit is {args.max_unusable_pct}%. No correction was applied. "
            f"See {K.T_QUARANTINE}."
        )

    if args.month:  # only corrections for order lines in that month
        s, e = K.month_bounds(args.month)
        in_month = lines.filter(K.ts_range("order_ts", s, e)).select("order_id", "line_no")
        usable = usable.join(in_month, ["order_id", "line_no"], "left_semi")
    # Freeze the corrections into a small in-memory table (at most ~1,900 rows) so the
    # MERGE source no longer reads order_lines, the table the MERGE is changing.
    # (Iceberg/Spark cannot plan a MERGE whose source refers back to its own target.)
    rows = usable.collect()
    if not rows:  # e.g. a month with no corrections: nothing to merge, no commit
        log.step(
            "merged",
            lines_changed=0,
            discount_changed_lines=0,
            discount_added_ghs="0.00",
            skipped="no corrections for order lines in scope",
        )
        return
    frozen = spark.createDataFrame(rows, usable.schema)
    frozen.createOrReplaceTempView("kk_corrections")
    # a line needs the MERGE if its discount differs OR it does not yet say why (mid-lab change)
    needs = (
        "t.discount_ghs <> c.correct_discount_ghs "
        "OR t.correction_reason IS NULL OR t.correction_reason <> c.reason "
        "OR t.correction_raised_on IS NULL OR t.correction_raised_on <> c.raised"
    )
    before = spark.sql(f"""
        SELECT count(*) AS lines,
               sum(CASE WHEN t.discount_ghs <> c.correct_discount_ghs THEN 1 ELSE 0 END) AS discount_lines,
               coalesce(sum(c.correct_discount_ghs - t.discount_ghs), 0) AS change_ghs
        FROM {K.T_ORDER_LINES} t JOIN kk_corrections c
          ON t.order_id = c.order_id AND t.line_no = c.line_no
        WHERE {needs}""").first()

    # Improvement (improvement.md): pin the table as it was just before and just after this
    # correction run with Iceberg tags, so an auditor's before/after view survives snapshot
    # expiry. Only when the merge will actually change lines.
    tags = {}
    if before["lines"]:
        stamp = log.started.strftime("%Y%m%dT%H%M%SZ")
        tags = {
            "before": f"corr_{args.month or 'all'}_{stamp}_before".replace("-", ""),
            "after": f"corr_{args.month or 'all'}_{stamp}_after".replace("-", ""),
        }
        spark.sql(
            f"ALTER TABLE {K.T_ORDER_LINES} CREATE TAG `{tags['before']}` RETAIN {K.AUDIT_TAG_DAYS} DAYS"
        )

    spark.sql(f"""
        MERGE INTO {K.T_ORDER_LINES} t
        USING kk_corrections c
        ON t.order_id = c.order_id AND t.line_no = c.line_no
        WHEN MATCHED AND ({needs}) THEN UPDATE SET
            t.discount_ghs = c.correct_discount_ghs,
            t.net_ghs = CAST(t.line_value_ghs - c.correct_discount_ghs AS DECIMAL(14,2)),
            t.correction_reason = c.reason,
            t.correction_raised_on = c.raised""")
    if tags:
        spark.sql(
            f"ALTER TABLE {K.T_ORDER_LINES} CREATE TAG `{tags['after']}` RETAIN {K.AUDIT_TAG_DAYS} DAYS"
        )
    snap, op, summ = K.last_snapshot(spark, K.T_ORDER_LINES)
    log.step(
        "merged",
        lines_changed=before["lines"],
        discount_changed_lines=before["discount_lines"],
        discount_added_ghs=str(before["change_ghs"]),
        snapshot_id=snap,
        operation=op,
        audit_tags=tags,
    )


if __name__ == "__main__":
    K.run_job("apply_corrections", main)
