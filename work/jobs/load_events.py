"""
Raw clickstream (both layouts) -> lake.kk.events.

Rules: event names unified (F-06), customer 0 = not logged in (F-11), price in
cedis (F-12), one copy per event_id (F-05), events outside the history window
dropped (F-16), events filed by their own time, not arrival date (F-09).

Full run replaces every month; --month YYYY-MM reads that month's old-layout
folder and new-layout files that arrived up to 7 days after the month ended,
and replaces only that month.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/load_events.py --copy dev
    docker compose exec spark spark-submit /home/jovyan/work/jobs/load_events.py --copy dev --month 2026-02
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402


def main(spark, args, log):
    root = K.data_root(args)
    raw = K.read_events(spark, root, args.month)
    log.step("schemas checked")
    K.check_event_types(raw)
    log.step("event types checked")

    # Rows are already grouped by day per task (clean_events); keep each task's rows in day
    # order so the table can be written without a second shuffle (write.distribution-mode
    # 'none', set by evolve_tables.py). Spark drops this sort if the order already holds.
    clean = K.clean_events(raw, args.month, spark.table(K.T_PRODUCTS)).sortWithinPartitions("event_date")
    K.overwrite_scope(clean, K.T_EVENTS, args.month, "event_ts")
    snap, op, summ = K.last_snapshot(spark, K.T_EVENTS)
    log.step(
        "written",
        snapshot_id=snap,
        operation=op,
        added_records=summ.get("added-records"),
        deleted_records=summ.get("deleted-records"),
        total_records=summ.get("total-records"),
        added_files=summ.get("added-data-files"),
    )


if __name__ == "__main__":
    K.run_job("load_events", main)
