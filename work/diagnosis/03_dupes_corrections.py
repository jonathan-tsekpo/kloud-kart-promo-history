"""
Step 3 of the 05A data diagnosis: evidence for the duplicates & corrections ADR.

- Re-exported order lines: how status changed between the first and the latest export.
- Finance corrections: are the 28 distinct keys exactly the 28 zero-discount
  app promo lines? Money change counted once per line.

Read-only. Aggregates only. Output also in work/diagnosis/out/<copy>/03_dupes_corrections.txt

Run (PowerShell, from the repository root):
    docker compose exec spark spark-submit /home/jovyan/work/diagnosis/03_dupes_corrections.py dev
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
OUT_PATH = f"{OUT_DIR}/03_dupes_corrections.txt"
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


spark = (
    SparkSession.builder.appName(f"diag03_{COPY}").config("spark.sql.session.timeZone", "UTC").getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
say(f"Duplicates and corrections, {ROOT}  (Spark {spark.version})")

d = read_all(spark, ROOT)
orders = d["orders"].cache()

# ---------------------------------------------------------------- re-exports
section("1. Re-exported lines: status in the FIRST export -> status in the LATEST export")
w = Window.partitionBy("order_id", "line_no")
ranked = (
    orders.withColumn("n_copies", F.count("*").over(w))
    .withColumn("first_exp", F.min("exported_at").over(w))
    .withColumn("last_exp", F.max("exported_at").over(w))
    .filter("n_copies > 1")
)
first = ranked.filter(F.col("exported_at") == F.col("first_exp")).select(
    "order_id",
    "line_no",
    F.col("status").alias("first_status"),
    F.col("export_date").alias("first_file"),
    "order_ts",
)
last = ranked.filter(F.col("exported_at") == F.col("last_exp")).select(
    "order_id", "line_no", F.col("status").alias("latest_status"), F.col("export_date").alias("latest_file")
)
tr = first.join(last, ["order_id", "line_no"])
table(tr.groupBy("first_file", "latest_file").count())
table(tr.groupBy("first_status", "latest_status").count().orderBy("first_status", "latest_status"))
say("  Days between order_ts and the first export, for lines whose status changed:")
table(
    tr.filter(F.col("first_status") != F.col("latest_status"))
    .groupBy(F.datediff(F.to_date("first_file"), F.to_date("order_ts")).alias("days_old_at_first_export"))
    .count()
    .orderBy("days_old_at_first_export"),
    max_rows=40,
)
say("  Copies with the SAME exported_at (would make 'latest wins' ambiguous):")
table(
    orders.groupBy("order_id", "line_no", "exported_at")
    .count()
    .filter("count > 1")
    .agg(F.count("*").alias("ties"))
)

# ---------------------------------------------------------------- corrections
section("2. Finance corrections vs zero-discount app promo lines")
latest = (
    orders.withColumn("rk", F.row_number().over(w.orderBy(F.desc("exported_at")))).filter("rk = 1").drop("rk")
)
promo_codes = d["promos"].select("promo_code")
zero_app = (
    latest.join(promo_codes, "promo_code", "left_semi")
    .filter((F.col("channel") == "app") & (F.col("discount_ghs") == 0))
    .select("order_id", "line_no")
    .withColumn("zero_line", F.lit(True))
)
cr = (
    d["corr"]
    .withColumn("line_no", F.expr("try_cast(line_no as int)"))
    .withColumn("disc_new", F.expr("try_cast(correct_discount_ghs as decimal(12,2))"))
)
cr_keys = (
    cr.filter(F.col("reason") == "promo discount not recorded on app orders")
    .groupBy("order_id", "line_no")
    .agg(F.count("*").alias("rows"), F.max("disc_new").alias("disc_new"))
    .withColumn("corrected", F.lit(True))
)
both = zero_app.join(cr_keys, ["order_id", "line_no"], "full")
table(
    both.agg(
        F.sum(F.when(F.col("zero_line") & F.col("corrected"), 1).otherwise(0)).alias("in_both"),
        F.sum(F.when(F.col("zero_line") & F.col("corrected").isNull(), 1).otherwise(0)).alias(
            "zero_line_not_corrected"
        ),
        F.sum(F.when(F.col("zero_line").isNull() & F.col("corrected"), 1).otherwise(0)).alias(
            "corrected_not_zero_line"
        ),
    )
)
say("  Discount added, counted ONCE per corrected line, by status of the line:")
lv = cr_keys.join(
    latest.select(
        "order_id",
        "line_no",
        "status",
        "discount_ghs",
        (F.col("quantity") * F.col("unit_price_ghs")).alias("line_value"),
    ),
    ["order_id", "line_no"],
)
table(
    lv.groupBy("status")
    .agg(
        F.count("*").alias("lines"),
        F.sum(F.col("disc_new") - F.col("discount_ghs")).alias("discount_added_ghs"),
        F.sum("line_value").alias("line_value_ghs"),
        F.round(F.expr("percentile_approx(disc_new / line_value, 0.5)"), 4).alias("median_new_disc_share"),
    )
    .orderBy("status")
)
table(lv.agg(F.sum(F.col("disc_new") - F.col("discount_ghs")).alias("total_once_ghs")))
table(
    cr.join(latest.select("order_id", "line_no", "discount_ghs"), ["order_id", "line_no"]).agg(
        F.sum(F.col("disc_new") - F.col("discount_ghs")).alias("total_if_applied_per_row_ghs")
    )
)

# ---------------------------------------------------------------- corrected value vs promo
section("3. Is Finance's corrected discount what the promotion promised?")
say("  expected = quantity * unit_price * discount_pct / 100 of the line's own promo code")
pct = d["promos"].select("promo_code", F.expr("try_cast(discount_pct as double)").alias("pct"))
chk = (
    lv.join(latest.select("order_id", "line_no", "promo_code"), ["order_id", "line_no"])
    .join(pct, "promo_code", "left")
    .withColumn("expected", F.round(F.col("line_value") * F.col("pct") / 100, 2))
    .withColumn("diff", F.col("disc_new") - F.col("expected"))
)
table(
    chk.groupBy("promo_code", "pct")
    .agg(
        F.count("*").alias("lines"),
        F.sum(F.when(F.abs(F.col("diff")) <= 0.01, 1).otherwise(0)).alias("equal_to_promo"),
        F.round(F.expr("percentile_approx(disc_new / line_value, 0.5)"), 4).alias("median_corrected_share"),
        F.sum("diff").alias("total_over_promo_ghs"),
    )
    .orderBy("promo_code")
)
say("  The same promo codes on OTHER channels/lines (discount actually recorded):")
codes = chk.select("promo_code").distinct()
table(
    latest.join(codes, "promo_code", "left_semi")
    .join(pct, "promo_code")
    .filter(F.col("discount_ghs") > 0)
    .groupBy("promo_code", "channel")
    .agg(
        F.count("*").alias("lines"),
        F.round(F.expr("percentile_approx(discount_ghs / (quantity * unit_price_ghs), 0.5)"), 4).alias(
            "median_share"
        ),
    )
    .orderBy("promo_code", "channel")
)

with open(OUT_PATH, "w", encoding="utf-8") as fh:
    fh.write("\n".join(_lines) + "\n")
print(f"\nWritten to {OUT_PATH}")
spark.stop()
