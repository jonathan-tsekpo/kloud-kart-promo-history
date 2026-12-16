"""
Mid-lab change (decided 2026-12-16), applied to the EXISTING tables without
rewriting two years of history. Safe to run again: each change is applied
only if it is not there yet.

1. Adwoa: "last 90 days, by day and by category"
   - events, order_lines: new column `category` (schema evolution: old files
     are not touched; their rows read as null until their month is rewritten).
   - events, order_lines: partition field months(ts) REPLACED WITH days(ts)
     (partition evolution: only NEW writes use days; old files keep months,
     Iceberg plans queries across both).
   The last 90 days are then rewritten with the normal one-month command
   (2026-07, 2026-08, 2026-09), which fills `category` and writes them by day.

2. Finance: "every corrected line says why"
   - order_lines: new columns `correction_reason`, `correction_raised_on`;
     apply_corrections.py fills them for corrected lines only.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/evolve_tables.py --copy dev
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402

CHANGES = {
    K.T_EVENTS: {"columns": [("category", "STRING")],
                 "partition": ("months(event_ts)", "days(event_ts)")},
    K.T_ORDER_LINES: {"columns": [("category", "STRING"), ("correction_reason", "STRING"),
                                  ("correction_raised_on", "DATE")],
                      "partition": ("months(order_ts)", "days(order_ts)")},
}


def partitioning(spark, table):
    """Current partition transforms, e.g. ['months(order_ts)'], from DESCRIBE TABLE."""
    out, inside = [], False
    for r in spark.sql(f"DESCRIBE TABLE {table}").collect():
        name = (r["col_name"] or "").strip()
        if name == "# Partitioning":
            inside = True
            continue
        if inside:
            if not name or name.startswith("#"):
                break
            if name.startswith("Part"):
                out.append(r["data_type"].strip())
    return out


def main(spark, args, log):
    for table, change in CHANGES.items():
        before_cols = spark.table(table).columns
        before_parts = partitioning(spark, table)

        missing = [(c, t) for c, t in change["columns"] if c not in before_cols]
        if missing:
            cols = ", ".join(f"{c} {t}" for c, t in missing)
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({cols})")

        old, new = change["partition"]
        if old in before_parts:
            spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD {old} WITH {new}")
        elif new not in before_parts:
            raise K.PipelineStop(f"{table}: unexpected partitioning {before_parts}; "
                                 f"expected {old} or {new}. Nothing changed.")

        spark.catalog.refreshTable(table)
        log.step(f"{table.split('.')[-1]} evolved",
                 columns_added=[c for c, _ in missing], partitioning_before=before_parts,
                 partitioning_now=partitioning(spark, table))


if __name__ == "__main__":
    K.run_job("evolve_tables", main)
