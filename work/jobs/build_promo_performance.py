"""
lake.kk.promo_performance: one row per promotion, what it did against normal days.

Window:   the promotion's own start..end, on its category (ALL = every category).
Baseline: the same clock hours on the 4 nearest EARLIER ordinary days, looking at
          most 30 days back. Ordinary = no promotion that day and not 12-13 July
          2025 (F-06). Decided 2026-12-16.
Sales:    delivered lines only (F-05), free gifts excluded. Corrections already
          applied (run apply_corrections.py first).
Flag:     is_month_end = window in a month's last 5 days, so many of its orders
          were still pending at export (F-05). Reported, not estimated.

Always rebuilds the whole table (74 rows); cheap compared with the loads.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/build_promo_performance.py --copy dev
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
from pyspark.sql import Window, functions as F  # noqa: E402


def windows(spark, promos):
    """One row per (promotion, day used): kind 'promo' or 'baseline'."""
    # window columns are prefixed w_ so they never clash with fact columns (order lines have promo_code too)
    p = (promos.select(F.col("promo_code").alias("w_code"), F.col("category").alias("w_category"), "starts_at", "ends_at")
         .withColumn("p_date", F.to_date("starts_at"))
         .withColumn("tod_s", F.unix_timestamp("starts_at") - F.unix_timestamp(F.col("p_date").cast("timestamp")))
         .withColumn("dur_s", F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at")))
    excluded = (promos.select(F.to_date("starts_at").alias("d"))
                .unionByName(spark.createDataFrame([(x,) for x in K.OUTAGE_DAYS], "d string")
                             .select(F.to_date("d").alias("d"))).distinct())
    cand = (p.withColumn("k", F.explode(F.sequence(F.lit(1), F.lit(K.BASELINE_LOOKBACK))))
            .withColumn("w_date", F.date_sub("p_date", F.col("k")))
            .filter(F.col("w_date") >= F.lit(K.WINDOW_START).cast("date"))
            .join(excluded, F.col("w_date") == F.col("d"), "left_anti"))
    rk = Window.partitionBy("w_code").orderBy("k")
    base = (cand.withColumn("rn", F.row_number().over(rk)).filter(F.col("rn") <= K.BASELINE_DAYS)
            .withColumn("kind", F.lit("baseline")))
    promo = p.withColumn("w_date", F.col("p_date")).withColumn("kind", F.lit("promo"))
    cols = ["w_code", "w_category", "kind", "w_date", "tod_s", "dur_s"]
    return (promo.select(*cols).unionByName(base.select(*cols))
            .withColumn("w_start", F.timestamp_seconds(
                F.unix_timestamp(F.col("w_date").cast("timestamp")) + F.col("tod_s")))
            .withColumn("w_end", F.timestamp_seconds(F.unix_timestamp("w_start") + F.col("dur_s")))
            .drop("tod_s", "dur_s"))


def in_window(fact, ts_col, date_col, w):
    """Facts (with a 'category' column) that fall inside a window on a matching category."""
    return (fact.join(F.broadcast(w), fact[date_col] == w["w_date"])
            .filter((F.col(ts_col) >= F.col("w_start")) & (F.col(ts_col) < F.col("w_end"))
                    & ((F.col("w_category") == "ALL") | (F.col("category") == F.col("w_category")))))


def build(spark, promos, products, order_lines, events):
    w = windows(spark, promos).cache()
    cat = F.broadcast(products.select("product_id", "category"))

    # category from the catalogue for every row (older rows have category null in the tables)
    ol = in_window(order_lines.drop("category").join(cat, "product_id", "left"), "order_ts", "order_date", w)
    sale = F.col("is_sale") & ~F.col("is_free_gift")
    o = ol.groupBy("w_code", "kind", "w_date").agg(
        F.countDistinct(F.when(sale, F.col("order_id"))).alias("orders"),
        F.sum(F.when(sale, F.col("quantity")).otherwise(0)).alias("units"),
        F.sum(F.when(sale, F.col("net_ghs")).otherwise(0)).alias("revenue_ghs"),
        F.sum(F.when(sale, F.col("discount_ghs")).otherwise(0)).alias("discount_ghs"),
        F.sum(F.when(F.col("status") == "pending", 1).otherwise(0)).alias("pending_lines"),
        F.count("*").alias("all_lines"))

    ev = in_window(events.drop("category").join(cat, "product_id", "left"), "event_ts", "event_date", w)
    e = ev.groupBy("w_code", "kind", "w_date").agg(
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_cart"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_events"))

    metrics = ["orders", "units", "revenue_ghs", "discount_ghs", "pending_lines", "all_lines",
               "views", "add_to_cart", "purchase_events"]
    per_day = (w.select("w_code", "kind", "w_date")
               .join(o, ["w_code", "kind", "w_date"], "left")
               .join(e, ["w_code", "kind", "w_date"], "left")
               .fillna(0, subset=metrics))

    promo_side = per_day.filter("kind = 'promo'").select(
        F.col("w_code").alias("promo_code"), *[F.col(m).alias(f"promo_{m}") for m in metrics])
    base_side = per_day.filter("kind = 'baseline'").groupBy(F.col("w_code").alias("promo_code")).agg(
        F.count("*").alias("baseline_days_used"),
        F.concat_ws(",", F.sort_array(F.collect_list(F.date_format("w_date", "yyyy-MM-dd"))))
        .alias("baseline_dates"),
        *[F.avg(m).alias(f"base_avg_{m}") for m in metrics])

    out = (promos.join(promo_side, "promo_code", "left").join(base_side, "promo_code", "left"))
    for m in ["orders", "units", "revenue_ghs", "views", "add_to_cart"]:
        out = out.withColumn(f"lift_{m}",
                             F.round(F.try_divide(F.col(f"promo_{m}").cast("double"),
                                                  F.col(f"base_avg_{m}").cast("double")), 3))
    out = (out
           .withColumn("promo_view_to_order_pct",
                       F.round(100 * F.try_divide(F.col("promo_orders").cast("double"),
                                                  F.col("promo_views").cast("double")), 2))
           .withColumn("promo_pending_share_pct",
                       F.round(100 * F.try_divide(F.col("promo_pending_lines").cast("double"),
                                                  F.col("promo_all_lines").cast("double")), 1)))
    for c in [c for c in out.columns if c.startswith("base_avg_")]:
        out = out.withColumn(c, F.round(c, 2))
    return out.orderBy("starts_at")


def main(spark, args, log):
    out = build(spark, spark.table(K.T_PROMOTIONS), spark.table(K.T_PRODUCTS),
                spark.table(K.T_ORDER_LINES), spark.table(K.T_EVENTS))
    out.writeTo(K.T_PROMO_PERF).using("iceberg").createOrReplace()
    t = spark.table(K.T_PROMO_PERF)
    log.step("written", promotions=t.count(),
             short_baseline=t.filter(F.col("baseline_days_used") < K.BASELINE_DAYS).count(),
             month_end_flagged=t.filter("is_month_end").count())


if __name__ == "__main__":
    K.run_job("build_promo_performance", main)
