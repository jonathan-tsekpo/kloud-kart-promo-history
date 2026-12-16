"""
Run the whole pipeline in one Spark session, in order, with one run summary.

Full rebuild:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history
One month only (same result as the full rebuild for that month):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2025-11

Order: tables -> mid-lab evolution (idempotent) -> reference -> order lines -> corrections -> events ->
promotion performance -> reconciliation. Maintenance is separate
(maintain_tables.py). The summary goes to work/runs/*_run_all_*.json; its
"status" is "ok" only if every step finished.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
import create_tables  # noqa: E402
import evolve_tables  # noqa: E402
import load_reference  # noqa: E402
import load_order_lines  # noqa: E402
import apply_corrections  # noqa: E402
import load_events  # noqa: E402
import build_promo_performance  # noqa: E402
import reconcile  # noqa: E402

STEPS = [("create_tables", create_tables), ("evolve_tables", evolve_tables),
         ("load_reference", load_reference),
         ("load_order_lines", load_order_lines), ("apply_corrections", apply_corrections),
         ("load_events", load_events), ("build_promo_performance", build_promo_performance),
         ("reconcile", reconcile)]


def main(spark, args, log):
    for name, mod in STEPS:
        log.step(f"START {name}")
        mod.main(spark, args, log)
        log.step(f"DONE {name}")


if __name__ == "__main__":
    K.run_job("run_all", main)
