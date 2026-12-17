"""
05 - checks for three things found by READING generate_history.py after data_findings.md
was drafted (rule set at the start of the diagnosis: the generator is read only afterwards, as a check;
anything found this way is labelled so). Read-only, on the curated tables; aggregates only.

  G1  App orders' clock: order time minus purchase-event time, by channel and month
      (the generator shifts app orders by +1 hour between 2025-03-01 and 2026-04-30).
  G2  One bulk buyer: share of quantity and revenue per customer; the largest one
      (the generator has a reseller, 0.4% of orders, 20-200 units per line).
  G3  One product standing in for unlaunched products: share of events and order lines
      per product (the generator swaps not-yet-launched products for its best-seller).

    docker compose exec spark spark-submit /home/jovyan/work/diagnosis/05_generator_check.py history
Output: work/diagnosis/out/<copy>/05_generator_check.txt
"""
import os
import sys

from pyspark.sql import SparkSession, functions as F

copy = sys.argv[1] if len(sys.argv) > 1 else "history"
out_dir = f"/home/jovyan/work/diagnosis/out/{copy}"
os.makedirs(out_dir, exist_ok=True)
out = open(f"{out_dir}/05_generator_check.txt", "w")


def say(t=""):
    print(t, flush=True)
    out.write(t + "\n")
    out.flush()        # so a crash part-way still leaves what was found


def table(df, n=60):
    rows = df.limit(n).collect()
    if not rows:
        say("    (none)")
        return
    cols = df.columns
    say("    " + " | ".join(cols))
    for r in rows:
        say("    " + " | ".join(str(r[c]) for c in cols))


spark = (SparkSession.builder.appName(f"kk_05_generator_check_{copy}")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
ol = spark.table("lake.kk.order_lines")
ev = spark.table("lake.kk.events")

say(f"05 generator check ({copy}) - curated tables lake.kk.*")

say("\nG1. Minutes from purchase event to order time, by channel and month (median, p90, share > 30 min)")
orders = ol.groupBy("order_id", "channel").agg(F.min("order_ts").alias("order_ts"))
buys = (ev.filter("event_type = 'purchase' AND order_id IS NOT NULL")
        .groupBy("order_id").agg(F.min("event_ts").alias("ev_ts")))
gap = (orders.join(buys, "order_id")
       .withColumn("m", F.date_format("order_ts", "yyyy-MM"))
       .withColumn("gap_min", (F.unix_timestamp("order_ts") - F.unix_timestamp("ev_ts")) / 60.0))
table(gap.groupBy("m", "channel").agg(
        F.count("*").alias("orders"),
        F.round(F.percentile_approx("gap_min", 0.5), 1).alias("median_min"),
        F.round(F.percentile_approx("gap_min", 0.9), 1).alias("p90_min"),
        F.round(F.avg((F.col("gap_min") > 30).cast("int")) * 100, 1).alias("pct_over_30"))
      .orderBy("m", "channel"), 200)

say("\nG2. Customers by quantity and delivered revenue (top 5) and the whole table")
tot = ol.agg(F.sum("quantity").alias("q"), F.sum("net_ghs").alias("r"), F.countDistinct("customer_id").alias("c")).first()
say(f"    all: customers {tot['c']:,}  units {tot['q']:,}  net GHS {float(tot['r']):,.2f}")
per = (ol.groupBy("customer_id").agg(F.countDistinct("order_id").alias("orders"),
                                       F.count("*").alias("lines"),
                                       F.sum("quantity").alias("units"),
                                       F.round(F.avg("quantity"), 1).alias("avg_qty"),
                                       F.round(F.sum("net_ghs"), 2).alias("net_ghs"))
       .withColumn("pct_units", F.round(F.col("units") / F.lit(tot["q"]) * 100, 2))
       .withColumn("pct_net", F.round(F.col("net_ghs") / F.lit(float(tot["r"])) * 100, 2)))
table(per.orderBy(F.desc("units")), 5)
say("    quantity per line, all lines: ")
table(ol.agg(F.expr("percentile_approx(quantity, 0.5)").alias("p50"),
             F.expr("percentile_approx(quantity, 0.99)").alias("p99"),
             F.max("quantity").alias("max"),
             F.sum((F.col("quantity") >= 20).cast("int")).alias("lines_qty_20_plus")))
say("    the biggest customer's share inside promotion windows (lines with a calendar promo code):")
big = per.orderBy(F.desc("units")).first()["customer_id"]
table(ol.filter(F.col("promo_code").isNotNull() & (F.col("promo_code") != "FREEGIFT"))
      .groupBy("promo_code").agg(
          F.round(F.sum(F.when(F.col("customer_id") == big, F.col("net_ghs")).otherwise(0)), 2).alias("big_customer_net"),
          F.round(F.sum("net_ghs"), 2).alias("all_net"))
      .withColumn("pct", F.round(F.col("big_customer_net") / F.col("all_net") * 100, 1))
      .orderBy(F.desc("pct")), 10)

say("\nG3. Products by share of events and of order lines (top 5)")
ne = ev.filter("product_id IS NOT NULL").count()
nl = ol.count()
pe = ev.filter("product_id IS NOT NULL").groupBy("product_id").agg(F.count("*").alias("events"))
pl = ol.groupBy("product_id").agg(F.count("*").alias("lines"))
both = (pe.join(pl, "product_id", "full")
        .withColumn("pct_events", F.round(F.col("events") / F.lit(ne) * 100, 2))
        .withColumn("pct_lines", F.round(F.col("lines") / F.lit(nl) * 100, 2)))
table(both.orderBy(F.desc("events")), 5)
say(f"    products: {both.count():,}; an even share would be {100 / 1200:.3f}% each")

out.close()
spark.stop()
