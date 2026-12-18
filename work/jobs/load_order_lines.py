"""
Raw order exports -> lake.kk.order_lines (latest export of each line wins).

Full run replaces every month; --month YYYY-MM replaces only that month
(selected by ORDER time, not by export file: F-13). Finance's corrections are
applied afterwards by apply_corrections.py, so a month rerun must be followed
by apply_corrections.py for the same month (run_all.py does both).

    docker compose exec spark spark-submit /home/jovyan/work/jobs/load_order_lines.py --copy dev
    docker compose exec spark spark-submit /home/jovyan/work/jobs/load_order_lines.py --copy dev --month 2025-11
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402


def main(spark, args, log):
    root = K.data_root(args)
    raw = K.read_order_lines(spark, root)
    clean = K.clean_order_lines(raw, spark.table(K.T_PRODUCTS))
    if args.month:
        s, e = K.month_bounds(args.month)
        clean = clean.filter(K.ts_range("order_ts", s, e))
    log.step("prepared", scope=args.month or "all")

    K.overwrite_scope(clean, K.T_ORDER_LINES, args.month, "order_ts")
    snap, op, summ = K.last_snapshot(spark, K.T_ORDER_LINES)
    log.step(
        "written",
        snapshot_id=snap,
        operation=op,
        added_records=summ.get("added-records"),
        deleted_records=summ.get("deleted-records"),
        total_records=summ.get("total-records"),
    )


if __name__ == "__main__":
    K.run_job("load_order_lines", main)
