"""
Step 2 of the 05A data diagnosis: cross-check the sources against each other
and dig into what 01_profile.py turned up.

Read-only on /home/jovyan/data. Aggregates only, plus business codes
(promo codes, dates, reasons) -- no order ids or customer ids printed.
Writes the same text to /home/jovyan/work/diagnosis/out/<copy>/02_crosscheck.txt

Run (PowerShell, from the repository root):
    docker compose exec spark spark-submit /home/jovyan/work/diagnosis/02_crosscheck.py dev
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
OUT_PATH = f"{OUT_DIR}/02_crosscheck.txt"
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


def shape(col):
    return F.regexp_replace(F.regexp_replace(col, "[0-9]", "9"), "[A-Za-z]", "A")


def n(cond):
    return F.sum(F.when(cond, 1).otherwise(0))


spark = (
    SparkSession.builder.appName(f"diag02_crosscheck_{COPY}")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
say(f"Cross-check of {ROOT}  (Spark {spark.version}, session time zone UTC)")

d = read_all(spark, ROOT)
orders = d["orders"].cache()
products = d["products"].cache()
corr = d["corr"].cache()
promos = (
    d["promos"]
    .withColumn("starts", F.expr("try_cast(starts_at_local as timestamp_ntz)"))
    .withColumn("ends", F.expr("try_cast(ends_at_local as timestamp_ntz)"))
    .withColumn("pct", F.expr("try_cast(discount_pct as double)"))
    .cache()
)

# One clickstream frame with both layouts made comparable.
# event_ts_ntz: the wall-clock reading in UTC (old layout has no zone, taken as-is).
click = (
    d["click_old"]
    .select(
        F.lit("old").alias("c_layout"),
        "event_id",
        "customer_id",
        "product_id",
        "event_type",
        F.col("event_ts").alias("event_ts_ntz"),
        F.col("price_ghs").alias("price_ghs"),
        "device",
        "order_id",
        F.lit(None).cast("string").alias("app_version"),
        F.lit(None).cast("date").alias("ingest_date"),
        "file",
    )
    .unionByName(
        d["click_new"].select(
            F.lit("new").alias("c_layout"),
            "event_id",
            "customer_id",
            "product_id",
            "event_type",
            F.col("event_ts").cast("timestamp_ntz").alias("event_ts_ntz"),
            (F.col("price_pesewas") / 100).alias("price_ghs"),
            "device",
            "order_id",
            "app_version",
            "ingest_date",
            "file",
        )
    )
).cache()

# ================================================================ A
section("A1. Purchase events vs orders, joined on order_id")
purch = click.filter(F.col("event_type") == "purchase")
table(
    purch.groupBy("c_layout").agg(
        F.count("*").alias("purchase_events"),
        n(F.col("order_id").isNull()).alias("no_order_id"),
        F.countDistinct("order_id").alias("distinct_order_ids"),
    )
)
o_ids = orders.select("order_id", "layout").distinct()
pe_ids = purch.filter(F.col("order_id").isNotNull()).select("order_id", "c_layout").distinct()
say("  Purchase-event order_ids with no order line, per click layout:")
table(pe_ids.join(o_ids.select("order_id"), "order_id", "left_anti").groupBy("c_layout").count())
say("  Orders with no purchase event, per order layout and order month:")
table(
    o_ids.join(pe_ids.select("order_id"), "order_id", "left_anti")
    .join(orders.select("order_id", F.date_format("order_ts", "yyyy-MM").alias("m")).distinct(), "order_id")
    .groupBy("layout", "m")
    .count()
    .orderBy("m"),
    max_rows=40,
)
say("  Purchase events per order_id (distribution):")
table(
    purch.filter(F.col("order_id").isNotNull())
    .groupBy("order_id")
    .count()
    .groupBy(F.col("count").alias("events_per_order"))
    .count()
    .orderBy("events_per_order")
)
say("  Order lines per order_id (distribution):")
table(
    orders.select("order_id", "line_no")
    .distinct()
    .groupBy("order_id")
    .count()
    .groupBy(F.col("count").alias("lines_per_order"))
    .count()
    .orderBy("lines_per_order")
)

section("A2. Time gap order_ts - purchase event_ts, in minutes (time zone check)")
one_order = orders.groupBy("order_id", "layout").agg(
    F.min("order_ts").alias("order_ts"), F.first("customer_id").alias("o_cust")
)
one_event = (
    purch.filter(F.col("order_id").isNotNull())
    .groupBy("order_id", "c_layout")
    .agg(F.min("event_ts_ntz").alias("ev_ts"), F.first("customer_id").alias("c_cust"))
)
pair = (
    one_order.join(one_event, "order_id")
    .withColumn(
        "gap_min",
        (
            F.unix_timestamp(F.col("order_ts").cast("timestamp"))
            - F.unix_timestamp(F.col("ev_ts").cast("timestamp"))
        )
        / 60,
    )
    .withColumn("m", F.date_format("order_ts", "yyyy-MM"))
).cache()
table(
    pair.groupBy("layout", "c_layout").agg(
        F.count("*").alias("orders"),
        F.expr("percentile_approx(gap_min, 0.05)").alias("p05"),
        F.expr("percentile_approx(gap_min, 0.5)").alias("median"),
        F.expr("percentile_approx(gap_min, 0.95)").alias("p95"),
        F.min("gap_min").alias("min"),
        F.max("gap_min").alias("max"),
    )
)
say("  Median gap per order month:")
table(
    pair.groupBy("m", "layout", "c_layout")
    .agg(F.count("*").alias("orders"), F.expr("percentile_approx(gap_min, 0.5)").alias("median_gap_min"))
    .orderBy("m"),
    max_rows=40,
)
say("  Gap rounded to whole hours (all months):")
table(
    pair.groupBy("layout", "c_layout", F.round(F.col("gap_min") / 60).alias("gap_hours"))
    .count()
    .orderBy("layout", "c_layout", "gap_hours"),
    max_rows=40,
)

section("A3. customer_id: orders vs clickstream for the same order")
table(
    pair.groupBy("layout", "c_layout").agg(
        F.count("*").alias("orders"),
        n(F.col("c_cust").isNull()).alias("click_cust_null"),
        n(F.col("o_cust") == F.col("c_cust").cast("string")).alias("equal_as_text"),
        n(F.expr("try_cast(regexp_replace(o_cust, '[^0-9]', '') as bigint)") == F.col("c_cust")).alias(
            "equal_digits_only"
        ),
    )
)
say("  Letter prefix shapes of order customer_id in the new layout:")
table(
    orders.filter(F.col("layout") == "new")
    .groupBy(F.regexp_extract("customer_id", "^([A-Za-z]*)", 1).alias("prefix"))
    .count()
)

# ================================================================ B
section("B1. Clickstream: duplicated event_ids (new layout) -- same content?")
content = [
    "customer_id",
    "product_id",
    "event_type",
    "event_ts_ntz",
    "price_ghs",
    "device",
    "order_id",
    "app_version",
]
dupk = (
    click.filter(F.col("c_layout") == "new")
    .withColumn("h", F.xxhash64(*content))
    .groupBy("event_id")
    .agg(
        F.count("*").alias("copies"),
        F.countDistinct("h").alias("versions"),
        F.countDistinct("file").alias("files"),
        F.countDistinct("ingest_date").alias("ingest_dates"),
        F.first("event_type").alias("event_type"),
    )
    .filter("copies > 1")
).cache()
table(
    dupk.agg(
        F.count("*").alias("dup_ids"),
        n(F.col("versions") == 1).alias("identical"),
        n(F.col("files") > 1).alias("in_different_files"),
        n(F.col("ingest_dates") > 1).alias("different_ingest_date"),
    )
)
table(dupk.groupBy("event_type").count().orderBy(F.desc("count")))
say("  Duplicated ids per event month:")
dmon = (
    click.filter(F.col("c_layout") == "new")
    .join(dupk.select("event_id"), "event_id", "left_semi")
    .groupBy(F.date_format("event_ts_ntz", "yyyy-MM").alias("m"))
    .count()
    .orderBy("m")
)
table(dmon, max_rows=30)

# ================================================================ C
section("C1. Orders: zero price vs promo code not in calendar")
cal = promos.select("promo_code").withColumn("in_calendar", F.lit(True))
oc = orders.join(cal, "promo_code", "left")
table(
    oc.groupBy(
        "layout",
        (F.col("unit_price_ghs") == 0).alias("price_zero"),
        F.when(F.col("promo_code").isNull(), "no code")
        .when(F.col("in_calendar"), "in calendar")
        .otherwise("NOT in calendar")
        .alias("promo"),
    )
    .count()
    .orderBy("layout", "price_zero", "promo")
)
say("  promo_code values NOT in the calendar:")
table(
    oc.filter(F.col("promo_code").isNotNull() & F.col("in_calendar").isNull())
    .groupBy("promo_code")
    .agg(F.count("*").alias("rows"), n(F.col("unit_price_ghs") == 0).alias("price_zero"))
    .orderBy(F.desc("rows")),
    max_rows=20,
)
say("  Zero-price lines: does the same product sell at a non-zero price elsewhere?")
zp = orders.filter(F.col("unit_price_ghs") == 0).select("product_id").distinct()
table(
    zp.join(
        orders.filter(F.col("unit_price_ghs") > 0)
        .select("product_id")
        .distinct()
        .withColumn("also_paid", F.lit(True)),
        "product_id",
        "left",
    )
    .groupBy("also_paid")
    .count()
)

section("C2. Promo lines: is the discount recorded? (by layout x channel)")
pl = (
    orders.join(promos.select("promo_code", "pct"), "promo_code")
    .withColumn("line_value", F.col("quantity") * F.col("unit_price_ghs"))
    .withColumn("disc_share", F.when(F.col("line_value") > 0, F.col("discount_ghs") / F.col("line_value")))
)
table(
    pl.groupBy("layout", "channel")
    .agg(
        F.count("*").alias("promo_lines"),
        n(F.col("discount_ghs") == 0).alias("discount_zero"),
        F.expr("percentile_approx(disc_share, 0.5)").alias("median_disc_share"),
        F.expr("percentile_approx(pct, 0.5)").alias("median_promo_pct"),
    )
    .orderBy("layout", "channel")
)
say("  Same, by order month (new layout, app channel only):")
table(
    pl.filter((F.col("layout") == "new") & (F.col("channel") == "app"))
    .groupBy(F.date_format("order_ts", "yyyy-MM").alias("m"))
    .agg(F.count("*").alias("promo_lines"), n(F.col("discount_ghs") == 0).alias("discount_zero"))
    .orderBy("m"),
    max_rows=30,
)
say("  Non-promo lines with a non-zero discount, by layout x channel:")
table(
    orders.filter(F.col("promo_code").isNull())
    .groupBy("layout", "channel")
    .agg(F.count("*").alias("lines"), n(F.col("discount_ghs") > 0).alias("discount_gt_0"))
    .orderBy("layout", "channel")
)

# ================================================================ D
section("D1. Finance corrections, by reason")
cr = (
    corr.withColumn("line_no_i", F.expr("try_cast(line_no as int)"))
    .withColumn("disc_new", F.expr("try_cast(correct_discount_ghs as decimal(12,2))"))
    .withColumn("id_shape", shape(F.col("order_id")))
)
# Latest export of each order line wins (re-exports carry updated status).
latest = (
    orders.withColumn(
        "rk", F.row_number().over(Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at")))
    )
    .filter("rk = 1")
    .drop("rk")
)
j = cr.join(
    latest.select(
        "order_id",
        F.col("line_no").alias("line_no_i"),
        "layout",
        "channel",
        "promo_code",
        F.col("discount_ghs").alias("disc_now"),
        "quantity",
        "unit_price_ghs",
        "status",
    ),
    ["order_id", "line_no_i"],
    "left",
)
table(
    j.groupBy("reason", "id_shape")
    .agg(
        F.count("*").alias("rows"),
        n(F.col("layout").isNotNull()).alias("matched"),
        n(F.col("layout") == "new").alias("new_layout"),
        n(F.col("channel") == "app").alias("app"),
        n(F.col("promo_code").isNotNull()).alias("has_promo"),
        n(F.col("disc_now") == 0).alias("disc_now_zero"),
        F.sum(F.col("disc_new") - F.col("disc_now")).alias("total_change_ghs"),
        n(F.col("disc_new") > F.col("quantity") * F.col("unit_price_ghs")).alias("new_disc_gt_line"),
    )
    .orderBy("reason", "id_shape")
)
say("  Status of matched corrected lines:")
table(j.filter(F.col("layout").isNotNull()).groupBy("reason", "status").count())
say("  Unmatched ids (8 digits): would dropping the first or last digit match an order?")
um = (
    j.filter(F.col("layout").isNull())
    .withColumn("digits", F.regexp_extract("order_id", "([0-9]+)$", 1))
    .withColumn("prefix", F.regexp_extract("order_id", "^([A-Za-z]+-)", 1))
)
okeys = orders.select("order_id", "line_no").distinct()
for label, expr in [
    ("drop_first_digit", F.concat("prefix", F.substring("digits", 2, 100))),
    ("drop_last_digit", F.concat("prefix", F.expr("substring(digits, 1, length(digits) - 1)"))),
]:
    cand = um.withColumn("cand", expr)
    hit = cand.join(
        okeys, (cand.cand == okeys.order_id) & (cand.line_no_i == okeys.line_no), "left_semi"
    ).count()
    say(f"  {label}: {hit} of {um.count()} would match")
say("  Duplicate correction rows (same key twice): reason and whether identical:")
table(
    cr.groupBy("order_id", "line_no_i")
    .agg(
        F.count("*").alias("n"), F.countDistinct("reason").alias("reasons"), F.first("reason").alias("reason")
    )
    .filter("n > 1")
    .groupBy("reason", "reasons")
    .count()
)
say("  How many app-channel promo lines in the new layout have discount 0,")
say("  compared with the corrections Finance raised for that reason:")
table(
    latest.filter(
        (F.col("layout") == "new") & (F.col("channel") == "app") & F.col("promo_code").isNotNull()
    ).agg(F.count("*").alias("app_promo_lines"), n(F.col("discount_ghs") == 0).alias("discount_zero"))
)

# ================================================================ E
section("E1. Null / odd values in clickstream")
table(
    click.groupBy("c_layout", "event_type")
    .agg(
        F.count("*").alias("rows"),
        n(F.col("customer_id").isNull()).alias("cust_null"),
        n(F.col("customer_id") <= 0).alias("cust_le_0"),
        n(F.col("product_id").isNull()).alias("product_null"),
        n(F.col("order_id").isNotNull()).alias("has_order_id"),
        n(F.col("price_ghs") == 0).alias("price_zero"),
    )
    .orderBy("event_type", "c_layout")
)
say("  app_version null by device (new layout):")
table(
    click.filter(F.col("c_layout") == "new")
    .groupBy("device")
    .agg(F.count("*").alias("rows"), n(F.col("app_version").isNull()).alias("app_version_null"))
)
say("  device values per layout:")
table(click.groupBy("c_layout", "device").count().orderBy("device", "c_layout"))

# ================================================================ G
section("G1. The switch-over: 2025-07-08 .. 2025-07-17")
table(
    click.filter(F.to_date("event_ts_ntz").between("2025-07-08", "2025-07-17"))
    .groupBy(F.to_date("event_ts_ntz").alias("day"))
    .pivot("c_layout", ["old", "new"])
    .count()
    .join(
        orders.filter(F.to_date("order_ts").between("2025-07-08", "2025-07-17"))
        .groupBy(F.to_date("order_ts").alias("day"))
        .agg(F.countDistinct("order_id").alias("orders")),
        "day",
        "full",
    )
    .orderBy("day")
)
say("  Promotions touching 2025-07-08 .. 2025-07-17:")
table(
    promos.filter((F.col("starts") < F.lit("2025-07-18")) & (F.col("ends") > F.lit("2025-07-08"))).select(
        "promo_code", "category", "discount_pct", "starts_at_local", "ends_at_local"
    )
)

section("G2. Promotions: the long ones and the ALL ones")
table(
    promos.withColumn(
        "minutes",
        (
            F.unix_timestamp(F.col("ends").cast("timestamp"))
            - F.unix_timestamp(F.col("starts").cast("timestamp"))
        )
        / 60,
    )
    .filter((F.col("minutes") != 120) | (F.col("category") == "ALL"))
    .select(
        "promo_code", "promo_name", "category", "discount_pct", "starts_at_local", "ends_at_local", "minutes"
    )
)

section("G3. Busiest clickstream days and whether a promotion starts that day")
daily = click.groupBy(F.to_date("event_ts_ntz").alias("day")).count()
pdays = promos.groupBy(F.to_date("starts").alias("day")).agg(
    F.concat_ws(",", F.collect_list("promo_code")).alias("promos"),
    F.min(F.hour("starts")).alias("start_hour"),
)
table(daily.join(pdays, "day", "left").orderBy(F.desc("count")), max_rows=25)
say("  Average events per day: promo-start days vs other days:")
table(
    daily.join(pdays, "day", "left")
    .groupBy(F.col("promos").isNotNull().alias("promo_day"))
    .agg(F.count("*").alias("days"), F.round(F.avg("count")).alias("avg_events"))
)

section("G4. Events dated after 2026-09-30")
table(
    click.filter(F.to_date("event_ts_ntz") > F.lit("2026-09-30"))
    .groupBy("c_layout", F.to_date("event_ts_ntz").alias("day"), "ingest_date")
    .agg(
        F.count("*").alias("rows"), F.min("event_ts_ntz").alias("first"), F.max("event_ts_ntz").alias("last")
    )
)

with open(OUT_PATH, "w", encoding="utf-8") as fh:
    fh.write("\n".join(_lines) + "\n")
say("")
say(f"Written to {OUT_PATH}")
spark.stop()
