"""
Step 4 of the 05A data diagnosis: are promotion orders returned, cancelled
or left pending more often than ordinary orders?  (Settles finding #5's rank.)

Uses the LATEST export of each order line (the agreed de-duplication rule).
Two views:
  A. by promo code on the line: calendar promo / FREEGIFT / none
  B. by when and what was bought: inside a promo window on a matching
     category (or an ALL promo) / inside a window, other category / outside
     every window
Plus pending by day of month (is "pending" just orders near the export date?).

Read-only. Aggregates only. Output in work/diagnosis/out/<copy>/04_return_rates.txt

Run (PowerShell, from the repository root):
    docker compose exec spark spark-submit /home/jovyan/work/diagnosis/04_return_rates.py dev
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kk_read import read_all  # noqa: E402
from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F

COPY = sys.argv[1] if len(sys.argv) > 1 else "dev"
ROOT = f"/home/jovyan/data/{COPY}"
OUT_DIR = f"/home/jovyan/work/diagnosis/out/{COPY}"
os.makedirs(OUT_DIR, exist_ok=True)
OUT_PATH = f"{OUT_DIR}/04_return_rates.txt"
_lines = []


def say(text=""):
    print(text, flush=True)
    _lines.append(str(text))


def table(df, max_rows=60):
    rows = df.limit(max_rows + 1).collect()
    say("  " + " | ".join(df.columns))
    for r in rows[:max_rows]:
        say("  " + " | ".join("null" if v is None else str(v) for v in r))
    if len(rows) > max_rows:
        say(f"  ... more than {max_rows} rows, truncated")


def section(title):
    say("")
    say("=" * 78)
    say(title)
    say("=" * 78)


def status_mix(df, *group_cols):
    """Share of lines (and of net line value) per status, per group."""
    st = F.col("status")
    return (
        df.groupBy(*group_cols)
        .agg(
            F.count("*").alias("lines"),
            F.round(100 * F.avg(F.when(st == "returned", 1).otherwise(0)), 2).alias("returned_pct"),
            F.round(100 * F.avg(F.when(st == "cancelled", 1).otherwise(0)), 2).alias("cancelled_pct"),
            F.round(100 * F.avg(F.when(st == "pending", 1).otherwise(0)), 2).alias("pending_pct"),
            F.round(100 * F.avg(F.when(st == "delivered", 1).otherwise(0)), 2).alias("delivered_pct"),
            # try_divide: a group whose lines are all worth 0 (FREEGIFT) gets null, not an error
            F.round(
                100 * F.try_divide(F.sum(F.when(st == "returned", F.col("net")).otherwise(0)), F.sum("net")),
                2,
            ).alias("returned_value_pct"),
        )
        .orderBy(*group_cols)
    )


spark = (
    SparkSession.builder.appName(f"diag04_{COPY}").config("spark.sql.session.timeZone", "UTC").getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
say(f"Return / cancel / pending rates, {ROOT}  (Spark {spark.version})")

d = read_all(spark, ROOT)
w = Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at"))
latest = (
    d["orders"]
    .withColumn("rk", F.row_number().over(w))
    .filter("rk = 1")
    .drop("rk")
    .withColumn("net", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
)
products = d["products"].select("product_id", "category")
promos = (
    d["promos"]
    .withColumn("starts", F.expr("try_cast(starts_at_local as timestamp_ntz)"))
    .withColumn("ends", F.expr("try_cast(ends_at_local as timestamp_ntz)"))
    .select(
        F.col("promo_code").alias("w_code"),
        F.col("category").alias("w_category"),
        "starts",
        "ends",
        F.to_date("starts").alias("w_date"),
    )
)

lines = latest.join(F.broadcast(products), "product_id", "left").cache()
say(f"  order lines after de-duplication (latest export wins): {lines.count():,}")

# ---------------------------------------------------------------- A
section("A. By promo code on the line")
a = lines.withColumn(
    "code_group",
    F.when(F.col("promo_code").isNull(), "no code")
    .when(F.col("promo_code") == "FREEGIFT", "FREEGIFT")
    .otherwise("calendar promo"),
)
table(status_mix(a, "code_group"))
say("  Same, split by layout (old / new platform):")
table(status_mix(a, "layout", "code_group"))

# ---------------------------------------------------------------- B
section("B. By order time: inside a promo window or not")
# Join on the calendar date first, then test the window (avoids a full
# nested-loop comparison against every promotion). Windows never cross midnight
# (120-minute flash sales end by 23:00; Black Friday runs 00:00 to 00:00).
inwin = (
    lines.select("order_id", "line_no", "order_ts", "category")
    .join(F.broadcast(promos), F.to_date("order_ts") == F.col("w_date"))
    .filter((F.col("order_ts") >= F.col("starts")) & (F.col("order_ts") < F.col("ends")))
    .withColumn("match", (F.col("w_category") == "ALL") | (F.col("w_category") == F.col("category")))
    .groupBy("order_id", "line_no")
    .agg(F.max("match").alias("match"), F.count("*").alias("windows_hit"))
)
say("  Lines falling in more than one promo window (overlap check):")
table(inwin.agg(F.sum(F.when(F.col("windows_hit") > 1, 1).otherwise(0)).alias("lines_in_2plus_windows")))
b = lines.join(inwin, ["order_id", "line_no"], "left").withColumn(
    "time_group",
    F.when(F.col("match"), "in window, promo category")
    .when(F.col("match").isNotNull(), "in window, other category")
    .otherwise("outside every window"),
)
table(status_mix(b, "time_group"))
say("  In-window lines: with vs without a promo code:")
table(
    status_mix(
        b.filter(F.col("time_group") == "in window, promo category").withColumn(
            "has_code", F.col("promo_code").isNotNull()
        ),
        "has_code",
    )
)

# ---------------------------------------------------------------- C
section("C. Pending by day of month (pending = ordered close to the export?)")
c = lines.withColumn("dom", F.dayofmonth("order_ts")).withColumn(
    "days_to_month_end", F.datediff(F.last_day("order_ts"), F.to_date("order_ts"))
)
table(
    c.groupBy(
        F.when(F.col("days_to_month_end") <= 6, "last 7 days of month")
        .otherwise("rest of month")
        .alias("part_of_month")
    ).agg(
        F.count("*").alias("lines"),
        F.round(100 * F.avg(F.when(F.col("status") == "pending", 1).otherwise(0)), 2).alias("pending_pct"),
    )
)
table(
    c.groupBy("days_to_month_end")
    .agg(
        F.count("*").alias("lines"),
        F.round(100 * F.avg(F.when(F.col("status") == "pending", 1).otherwise(0)), 2).alias("pending_pct"),
    )
    .orderBy("days_to_month_end"),
    max_rows=32,
)
say("  Promo windows that fall in the last 7 days of a month:")
table(
    promos.withColumn("days_to_month_end", F.datediff(F.last_day("starts"), F.col("w_date")))
    .filter("days_to_month_end <= 6")
    .select("w_code", "w_category", "starts", "days_to_month_end")
    .orderBy("starts"),
    max_rows=40,
)

with open(OUT_PATH, "w", encoding="utf-8") as fh:
    fh.write("\n".join(_lines) + "\n")
print(f"\nWritten to {OUT_PATH}")
spark.stop()
