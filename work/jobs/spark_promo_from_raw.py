"""
The SAME job as work/baseline/duckdb_promo.py, in Spark, for a fair comparison
(measurement report + "is distributed processing justified?" ADR).

From the raw exports straight to the 74-row promotion table; no Iceberg tables are
written. Same rules as the pipeline, same steps as DuckDB:
- order lines: both layouts, latest export, window filter, corrections as replacement
- events: both layouts unified, filtered to the days any window covers, THEN one copy
  per event_id (same order of work as DuckDB)
- the 4-ordinary-day baseline and metrics from build_promo_performance.py (shared code)
Writes work/baseline/spark_promo_<copy>.csv (74 rows) and a run summary with timings.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/spark_promo_from_raw.py --copy history
Tuning experiments (each run's settings are recorded in its run summary):
    ... --no-prune                                    # the original version (all event columns shuffled)
    ... --conf spark.sql.shuffle.partitions=32        # one Spark setting for this run only
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
import apply_corrections  # noqa: E402
import build_promo_performance as B  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

OUT_DIR = "/home/jovyan/work/baseline"


def main(spark, args, log):
    root = K.data_root(args)
    products = K.read_products(spark, root)
    promos = K.read_promotions(spark, root)
    w = B.windows(spark, promos)
    days = [r[0] for r in w.select("w_date").distinct().collect()]
    log.step("reference + windows", window_days=len(days))

    lines = K.clean_order_lines(K.read_order_lines(spark, root))
    usable, _, counts = apply_corrections.prepare(spark, root, lines)
    corr = usable.select("order_id", "line_no", F.col("correct_discount_ghs").alias("_cd"))
    lines = (lines.join(F.broadcast(corr), ["order_id", "line_no"], "left")
             .withColumn("discount_ghs", F.coalesce("_cd", "discount_ghs").cast("decimal(12,2)"))
             .withColumn("net_ghs", (F.col("line_value_ghs") - F.col("discount_ghs")).cast("decimal(14,2)"))
             .drop("_cd"))
    log.step("order lines + corrections planned", corrections=counts["usable_lines"])

    raw = K.read_events(spark, root)
    ev = (raw.withColumn("event_date", F.to_date("event_ts"))
          .filter(F.col("event_date").isin(days)))
    if not args.no_prune:
        # Tuning hypothesis 1 (2026-12-16): carry only the 5 columns the promotion table
        # needs through the duplicate-removal shuffle, instead of every event column.
        ev = ev.select("event_id", "event_type", "event_ts", "event_date", "product_id")
    ev = ev.dropDuplicates(["event_id"])
    log.step("events planned (file layout checked)", pruned=not args.no_prune)

    out = B.build(spark, promos, products, lines, ev).toPandas()   # the one big action
    log.step("promotion table computed", rows=len(out))

    os.makedirs(OUT_DIR, exist_ok=True)
    path = f"{OUT_DIR}/spark_promo_{args.copy}.csv"
    out.to_csv(path, index=False)
    log.step("written", path=path)


if __name__ == "__main__":
    K.run_job("spark_promo_from_raw", main)
