"""
Step 1 of the 05A data diagnosis: profile every source and test the
hypotheses raised by 00_inventory.py.

Read-only on /home/jovyan/data. Every source is read with an explicit schema.
Prints AGGREGATES ONLY (counts, ranges, value shapes) -- no order ids,
customer ids or other row-level values -- and writes the same text to
/home/jovyan/work/diagnosis/out/<copy>/01_profile.txt

Run (PowerShell, from the repository root):
    docker compose exec spark spark-submit /home/jovyan/work/diagnosis/01_profile.py dev
"""

import glob
import os
import sys

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

COPY = sys.argv[1] if len(sys.argv) > 1 else "dev"
ROOT = f"/home/jovyan/data/{COPY}"
WINDOW_START, WINDOW_END = "2024-10-01", "2026-09-30"  # Brief fact: history window

OUT_DIR = f"/home/jovyan/work/diagnosis/out/{COPY}"
os.makedirs(OUT_DIR, exist_ok=True)
OUT_PATH = f"{OUT_DIR}/01_profile.txt"
_lines = []


def say(text=""):
    print(text, flush=True)
    _lines.append(str(text))


def table(df, max_rows=60):
    """Print a small aggregate DataFrame as plain text."""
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
    """Shape of a string value without the value: digits->9, letters->A."""
    return F.regexp_replace(F.regexp_replace(col, "[0-9]", "9"), "[A-Za-z]", "A")


spark = (
    SparkSession.builder.appName(f"diag01_profile_{COPY}")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
say(f"Profile of {ROOT}  (Spark {spark.version}, session time zone UTC)")

# ---------------------------------------------------------------- schemas
# Written from what 00_inventory.py reported for each layout.
CLICK_OLD = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("session_id", T.StringType()),
        T.StructField("customer_id", T.LongType()),
        T.StructField("product_id", T.IntegerType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("event_ts", T.TimestampNTZType()),  # no time zone in file
        T.StructField("price_ghs", T.DoubleType()),
        T.StructField("device", T.StringType()),
        T.StructField("city", T.StringType()),
        T.StructField("referrer", T.StringType()),
        T.StructField("order_id", T.StringType()),
    ]
)
CLICK_NEW = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("session_id", T.StringType()),
        T.StructField("customer_id", T.LongType()),
        T.StructField("product_id", T.IntegerType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("event_ts", T.TimestampType()),  # UTC in file
        T.StructField("price_pesewas", T.LongType()),
        T.StructField("device", T.StringType()),
        T.StructField("city", T.StringType()),
        T.StructField("referrer", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("app_version", T.StringType()),
    ]
)


def orders_schema(customer_type):
    return T.StructType(
        [
            T.StructField("order_id", T.StringType()),
            T.StructField("line_no", T.IntegerType()),
            T.StructField("customer_id", customer_type),
            T.StructField("product_id", T.IntegerType()),
            T.StructField("quantity", T.IntegerType()),
            T.StructField("unit_price_ghs", T.DecimalType(12, 2)),
            T.StructField("discount_ghs", T.DecimalType(12, 2)),
            T.StructField("promo_code", T.StringType()),
            T.StructField("order_ts", T.TimestampNTZType()),
            T.StructField("channel", T.StringType()),
            T.StructField("city", T.StringType()),
            T.StructField("status", T.StringType()),
            T.StructField("exported_at", T.TimestampNTZType()),
        ]
    )


PRODUCTS = T.StructType(
    [
        T.StructField("product_id", T.IntegerType()),
        T.StructField("product_name", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("subcategory", T.StringType()),
        T.StructField("brand", T.StringType()),
        T.StructField("list_price_ghs", T.DecimalType(12, 2)),
        T.StructField("launched_on", T.DateType()),
    ]
)
# CSVs read as all-strings on purpose: a value that does not parse shows up
# as a counted failure instead of a silent null.
PROMOS = T.StructType(
    [
        T.StructField(c, T.StringType())
        for c in [
            "promo_code",
            "promo_name",
            "category",
            "hero_product_id",
            "discount_pct",
            "starts_at_local",
            "ends_at_local",
        ]
    ]
    + [T.StructField("_corrupt", T.StringType())]
)
CORR = T.StructType(
    [
        T.StructField(c, T.StringType())
        for c in ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]
    ]
    + [T.StructField("_corrupt", T.StringType())]
)

# ---------------------------------------------------------------- reads
click_old = (
    spark.read.schema(CLICK_OLD)
    .parquet(f"{ROOT}/clickstream/year=*/month=*")
    .withColumn("file", F.col("_metadata.file_path"))
)
click_new = (
    spark.read.schema(CLICK_NEW)
    .parquet(f"{ROOT}/clickstream/ingest_date=*")
    .withColumn("file", F.col("_metadata.file_path"))
    .withColumn("ingest_date", F.to_date(F.regexp_extract("file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)))
)

order_files = sorted(glob.glob(f"{ROOT}/orders/*/*.parquet"))
o_old_files = [f for f in order_files if str(pq.read_schema(f).field("customer_id").type) == "int64"]
o_new_files = [f for f in order_files if f not in o_old_files]
orders_old = spark.read.schema(orders_schema(T.LongType())).parquet(*o_old_files)
orders_new = spark.read.schema(orders_schema(T.StringType())).parquet(*o_new_files)
# _metadata (the source file path) must be taken per read, before the union.
orders = (
    orders_old.withColumn("file", F.col("_metadata.file_path"))
    .withColumn("layout", F.lit("old"))
    .withColumn("customer_id", F.col("customer_id").cast("string"))
    .unionByName(
        orders_new.withColumn("file", F.col("_metadata.file_path")).withColumn("layout", F.lit("new"))
    )
)
orders = orders.withColumn("export_date", F.regexp_extract("file", r"export_date=([0-9-]+)", 1)).cache()

products = spark.read.schema(PRODUCTS).parquet(f"{ROOT}/reference/products.parquet").cache()
promos = (
    spark.read.schema(PROMOS)
    .option("header", True)
    .option("columnNameOfCorruptRecord", "_corrupt")
    .csv(f"{ROOT}/reference/promotions.csv")
    .cache()
)
corr = (
    spark.read.schema(CORR)
    .option("header", True)
    .option("columnNameOfCorruptRecord", "_corrupt")
    .csv(f"{ROOT}/corrections/finance_corrections.csv")
    .cache()
)

# ================================================================ CLICKSTREAM
section("C1. Clickstream rows per layout and EVENT month")
c_old = click_old.select(
    "event_id", F.lit("old").alias("layout"), F.to_date("event_ts").alias("event_date"), "event_type"
)
c_new = click_new.select(
    "event_id", F.lit("new").alias("layout"), F.to_date("event_ts").alias("event_date"), "event_type"
)
c_all = c_old.unionByName(c_new).cache()
table(
    c_all.groupBy("layout", F.date_format("event_date", "yyyy-MM").alias("event_month"))
    .count()
    .orderBy("event_month", "layout"),
    max_rows=80,
)

section("C2. Totals, distinct event_id, dates outside the history window, null event_ts")
table(
    c_all.groupBy("layout").agg(
        F.count("*").alias("rows"),
        F.countDistinct("event_id").alias("distinct_event_id"),
        F.sum(F.when(F.col("event_id").isNull(), 1).otherwise(0)).alias("null_event_id"),
        F.sum(F.when(F.col("event_date").isNull(), 1).otherwise(0)).alias("null_event_ts"),
        F.sum(F.when(F.col("event_date") < F.lit(WINDOW_START), 1).otherwise(0)).alias("before_window"),
        F.sum(F.when(F.col("event_date") > F.lit(WINDOW_END), 1).otherwise(0)).alias("after_window"),
        F.min("event_date").alias("min_date"),
        F.max("event_date").alias("max_date"),
    )
)

section("C3. event_id duplicated WITHIN a layout (ids seen more than once)")
dup_in = c_all.groupBy("layout", "event_id").count().filter("count > 1")
table(
    dup_in.groupBy("layout").agg(
        F.count("*").alias("dup_ids"),
        F.sum("count").alias("rows_involved"),
        F.max("count").alias("max_copies"),
    )
)

section("C4. event_id present in BOTH layouts (overlap at the platform move)")
shared = (
    c_old.select("event_id", F.col("event_date").alias("old_date"))
    .distinct()
    .join(c_new.select("event_id", F.col("event_date").alias("new_date")).distinct(), "event_id")
)
table(
    shared.agg(
        F.count("*").alias("shared_ids"),
        F.min("old_date").alias("min_date"),
        F.max("old_date").alias("max_date"),
        F.sum(F.when(F.col("old_date") != F.col("new_date"), 1).otherwise(0)).alias("date_differs"),
    )
)
say("  Overlap window: rows per layout per day, 2025-07-01 .. 2025-07-31")
table(
    c_all.filter(F.col("event_date").between("2025-07-01", "2025-07-31"))
    .groupBy("event_date")
    .pivot("layout", ["old", "new"])
    .count()
    .orderBy("event_date"),
    max_rows=40,
)

section("C5. New layout: days between event date and ingest_date (late arrivals)")
lag = click_new.withColumn("lag_days", F.datediff("ingest_date", F.to_date("event_ts")))
table(
    lag.groupBy(
        F.when(F.col("lag_days") < 0, "negative (ingested before event)")
        .when(F.col("lag_days") == 0, "0")
        .when(F.col("lag_days") == 1, "1")
        .when(F.col("lag_days") <= 7, "2-7")
        .when(F.col("lag_days") <= 31, "8-31")
        .otherwise(">31")
        .alias("lag_bucket")
    )
    .count()
    .orderBy("lag_bucket")
)
table(
    lag.agg(
        F.max("lag_days").alias("max_lag_days"),
        F.min("lag_days").alias("min_lag_days"),
        F.min("ingest_date").alias("first_ingest"),
        F.max("ingest_date").alias("last_ingest"),
    )
)

section("C6. event_type values per layout")
table(c_all.groupBy("layout", "event_type").count().orderBy("event_type", "layout"))

section("C7. Price per layout (both shown in GHS: new = pesewas / 100)")
table(
    click_old.select(F.lit("old").alias("layout"), F.col("price_ghs").alias("p"))
    .unionByName(click_new.select(F.lit("new").alias("layout"), (F.col("price_pesewas") / 100).alias("p")))
    .groupBy("layout")
    .agg(
        F.count("p").alias("non_null"),
        F.sum(F.when(F.col("p").isNull(), 1).otherwise(0)).alias("nulls"),
        F.sum(F.when(F.col("p") <= 0, 1).otherwise(0)).alias("le_zero"),
        F.min("p").alias("min"),
        F.expr("percentile_approx(p, 0.5)").alias("median"),
        F.max("p").alias("max"),
    )
)

section("C8. Nulls per column, per layout")
for name, df in [("old", click_old.drop("file")), ("new", click_new.drop("file", "ingest_date"))]:
    say(f"  layout {name}:")
    table(df.agg(*[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in df.columns]))

section("C9. Clickstream product_id not in products")
prod_ids = products.select("product_id").distinct()
for name, df in [("old", click_old), ("new", click_new)]:
    missing = df.select("product_id").join(prod_ids, "product_id", "left_anti").count()
    say(f"  layout {name}: rows with product_id not in products = {missing:,}")

# ================================================================ ORDERS
section("O1. Orders per export file: rows, order_ts range, exported_at range")
table(
    orders.groupBy("layout", "export_date")
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("order_id").alias("orders"),
        F.min("order_ts").alias("min_order_ts"),
        F.max("order_ts").alias("max_order_ts"),
        F.min("exported_at").alias("min_exported_at"),
        F.max("exported_at").alias("max_exported_at"),
    )
    .orderBy("export_date"),
    max_rows=40,
)

section("O2. Duplicate (order_id, line_no) keys")
content_cols = [
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "order_ts",
    "channel",
    "city",
    "status",
]
keyed = (
    orders.withColumn("content_hash", F.xxhash64(*content_cols))
    .groupBy("order_id", "line_no")
    .agg(
        F.count("*").alias("copies"),
        F.countDistinct("content_hash").alias("versions"),
        F.countDistinct("export_date").alias("files"),
        F.countDistinct("status").alias("statuses"),
        F.countDistinct("layout").alias("layouts"),
    )
)
table(
    keyed.agg(
        F.count("*").alias("distinct_keys"),
        F.sum("copies").alias("rows"),
        F.sum(F.when(F.col("copies") > 1, 1).otherwise(0)).alias("keys_dup"),
        F.sum(F.when((F.col("copies") > 1) & (F.col("versions") == 1), 1).otherwise(0)).alias(
            "dup_identical"
        ),
        F.sum(F.when(F.col("versions") > 1, 1).otherwise(0)).alias("dup_content_differs"),
        F.sum(F.when(F.col("statuses") > 1, 1).otherwise(0)).alias("dup_status_differs"),
        F.sum(F.when(F.col("files") > 1, 1).otherwise(0)).alias("dup_across_files"),
        F.sum(F.when(F.col("layouts") > 1, 1).otherwise(0)).alias("dup_across_layouts"),
        F.max("copies").alias("max_copies"),
    )
)
say("  Which columns differ inside duplicated keys (count of keys):")
dup_keys = keyed.filter("copies > 1").select("order_id", "line_no")
dups = orders.join(dup_keys, ["order_id", "line_no"])
table(
    dups.groupBy("order_id", "line_no")
    .agg(
        *[
            F.countDistinct(F.coalesce(F.col(c).cast("string"), F.lit("<null>"))).alias(c)
            for c in content_cols + ["exported_at"]
        ]
    )
    .agg(*[F.sum(F.when(F.col(c) > 1, 1).otherwise(0)).alias(c) for c in content_cols + ["exported_at"]])
)

section("O3. status values per layout")
table(orders.groupBy("layout", "status").count().orderBy("status", "layout"))

section("O4. channel values per layout")
table(orders.groupBy("layout", "channel").count().orderBy("channel", "layout"))

section("O5. customer_id shape per layout (digits->9, letters->A; no values shown)")
table(
    orders.groupBy("layout", shape(F.col("customer_id")).alias("shape")).count().orderBy(F.desc("count")),
    max_rows=20,
)

section("O6. Value checks per layout")
table(
    orders.groupBy("layout").agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("order_ts").isNull(), 1).otherwise(0)).alias("null_order_ts"),
        F.sum(F.when(F.to_date("order_ts") < F.lit(WINDOW_START), 1).otherwise(0)).alias("before_window"),
        F.sum(F.when(F.to_date("order_ts") > F.lit(WINDOW_END), 1).otherwise(0)).alias("after_window"),
        F.sum(F.when(F.col("quantity") <= 0, 1).otherwise(0)).alias("qty_le_0"),
        F.sum(F.when(F.col("unit_price_ghs") <= 0, 1).otherwise(0)).alias("price_le_0"),
        F.sum(F.when(F.col("discount_ghs") < 0, 1).otherwise(0)).alias("disc_lt_0"),
        F.sum(
            F.when(F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs"), 1).otherwise(0)
        ).alias("disc_gt_line_value"),
        F.sum(F.when(F.col("promo_code").isNotNull(), 1).otherwise(0)).alias("has_promo_code"),
        F.min("quantity").alias("min_qty"),
        F.max("quantity").alias("max_qty"),
        F.min("unit_price_ghs").alias("min_price"),
        F.max("unit_price_ghs").alias("max_price"),
    )
)

section("O7. Orders: product_id not in products, promo_code not in promotions")
promo_codes = promos.select(F.col("promo_code")).distinct()
table(
    orders.join(prod_ids, "product_id", "left_anti")
    .groupBy("layout")
    .count()
    .withColumnRenamed("count", "rows_product_not_in_catalogue")
)
table(
    orders.filter(F.col("promo_code").isNotNull())
    .join(promo_codes, "promo_code", "left_anti")
    .groupBy("layout")
    .count()
    .withColumnRenamed("count", "rows_promo_code_not_in_calendar")
)

section("O8. Orders: hour-of-day of order_ts per layout (time zone check)")
table(
    orders.groupBy(F.hour("order_ts").alias("hour")).pivot("layout", ["old", "new"]).count().orderBy("hour"),
    max_rows=30,
)
say("  Clickstream hour-of-day per layout, for comparison:")
table(
    click_old.select(F.lit("old").alias("layout"), F.hour("event_ts").alias("hour"))
    .unionByName(click_new.select(F.lit("new").alias("layout"), F.hour("event_ts").alias("hour")))
    .groupBy("hour")
    .pivot("layout", ["old", "new"])
    .count()
    .orderBy("hour"),
    max_rows=30,
)

# ================================================================ PRODUCTS
section("P1. Products: rows, distinct product_id, duplicated ids")
p_keys = products.groupBy("product_id").agg(
    F.count("*").alias("copies"),
    F.countDistinct("category").alias("categories"),
    F.countDistinct(F.xxhash64(*[c for c in products.columns if c != "product_id"])).alias("versions"),
)
table(
    p_keys.agg(
        F.count("*").alias("distinct_ids"),
        F.sum("copies").alias("rows"),
        F.sum(F.when(F.col("copies") > 1, 1).otherwise(0)).alias("dup_ids"),
        F.sum(F.when((F.col("copies") > 1) & (F.col("versions") == 1), 1).otherwise(0)).alias(
            "dup_identical"
        ),
        F.sum(F.when(F.col("categories") > 1, 1).otherwise(0)).alias("dup_category_differs"),
        F.max("copies").alias("max_copies"),
    )
)
say("  Category values:")
table(products.groupBy("category").count().orderBy("category"))
table(
    products.agg(
        *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}") for c in products.columns]
    )
)

# ================================================================ PROMOTIONS
section("R1. Promotions: parsing and sanity")
pr = (
    promos.withColumn("starts", F.expr("try_cast(starts_at_local as timestamp_ntz)"))
    .withColumn("ends", F.expr("try_cast(ends_at_local as timestamp_ntz)"))
    .withColumn("pct", F.expr("try_cast(discount_pct as double)"))
    .withColumn("hero", F.expr("try_cast(hero_product_id as int)"))
)
table(
    pr.agg(
        F.count("*").alias("rows"),
        F.countDistinct("promo_code").alias("distinct_codes"),
        F.sum(F.when(F.col("_corrupt").isNotNull(), 1).otherwise(0)).alias("corrupt_rows"),
        F.sum(F.when(F.col("starts").isNull(), 1).otherwise(0)).alias("starts_unparsed"),
        F.sum(F.when(F.col("ends").isNull(), 1).otherwise(0)).alias("ends_unparsed"),
        F.sum(F.when(F.col("ends") <= F.col("starts"), 1).otherwise(0)).alias("ends_not_after_start"),
        F.sum(F.when(F.col("pct").isNull() & F.col("discount_pct").isNotNull(), 1).otherwise(0)).alias(
            "pct_unparsed"
        ),
        F.min("starts").alias("first_start"),
        F.max("ends").alias("last_end"),
    )
)
say("  Starts/ends text shapes (digits->9):")
table(
    pr.groupBy(
        shape(F.col("starts_at_local")).alias("starts_shape"),
        shape(F.col("ends_at_local")).alias("ends_shape"),
    ).count()
)
say("  Duration in minutes:")
table(
    pr.groupBy(((F.unix_timestamp("ends") - F.unix_timestamp("starts")) / 60).alias("minutes"))
    .count()
    .orderBy("minutes")
)
say("  Category values (and whether the category exists in products):")
cats = products.select("category").distinct().withColumn("in_products", F.lit(True))
table(pr.groupBy("category").count().join(cats, "category", "left").orderBy("category"))
say("  hero_product_id not in products:")
table(
    pr.filter(F.col("hero").isNotNull())
    .join(prod_ids.withColumnRenamed("product_id", "hero"), "hero", "left_anti")
    .agg(F.count("*").alias("rows"))
)
say("  Overlapping promotions (pairs whose windows intersect):")
a, b = pr.alias("a"), pr.alias("b")
ov = a.join(
    b,
    (F.col("a.promo_code") < F.col("b.promo_code"))
    & (F.col("a.starts") < F.col("b.ends"))
    & (F.col("b.starts") < F.col("a.ends")),
)
table(
    ov.agg(
        F.count("*").alias("overlapping_pairs"),
        F.sum(
            F.when(
                (F.col("a.category") == F.col("b.category"))
                | (F.col("a.category") == "ALL")
                | (F.col("b.category") == "ALL"),
                1,
            ).otherwise(0)
        ).alias("pairs_same_or_ALL_category"),
    )
)

# ================================================================ CORRECTIONS
section("F1. Finance corrections: raw lines vs parsed rows")
raw_lines = spark.read.text(f"{ROOT}/corrections/finance_corrections.csv").count()
say(f"  physical lines in file (incl. header) = {raw_lines:,}")
cr = (
    corr.withColumn("line_no_i", F.expr("try_cast(line_no as int)"))
    .withColumn("disc", F.expr("try_cast(correct_discount_ghs as decimal(12,2))"))
    .withColumn("raised", F.expr("try_cast(raised_on as date)"))
)
table(
    cr.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("_corrupt").isNotNull(), 1).otherwise(0)).alias("corrupt_rows"),
        F.sum(F.when(F.col("order_id").isNull(), 1).otherwise(0)).alias("null_order_id"),
        F.sum(F.when(F.col("line_no_i").isNull(), 1).otherwise(0)).alias("line_no_unparsed"),
        F.sum(F.when(F.col("disc").isNull(), 1).otherwise(0)).alias("discount_unparsed"),
        F.sum(F.when(F.col("disc") < 0, 1).otherwise(0)).alias("discount_negative"),
        F.sum(F.when(F.col("raised").isNull(), 1).otherwise(0)).alias("raised_on_unparsed"),
        F.min("raised").alias("first_raised"),
        F.max("raised").alias("last_raised"),
    )
)
say("  Text shapes (digits->9, letters->A) of order_id / line_no / discount / raised_on:")
for c in ["order_id", "line_no", "correct_discount_ghs", "raised_on"]:
    say(f"  -- {c}")
    table(cr.groupBy(shape(F.col(c)).alias("shape")).count().orderBy(F.desc("count")), max_rows=10)
say("  reason values:")
table(cr.groupBy("reason").count().orderBy(F.desc("count")), max_rows=30)
say("  Same (order_id, line_no) corrected more than once:")
table(
    cr.groupBy("order_id", "line_no_i")
    .agg(F.count("*").alias("n"), F.countDistinct("disc").alias("values"))
    .filter("n > 1")
    .agg(
        F.count("*").alias("keys"),
        F.sum("n").alias("rows"),
        F.sum(F.when(F.col("values") > 1, 1).otherwise(0)).alias("conflicting_values"),
    )
)
say("  Match against orders (exact order_id text and line_no):")
okeys = orders.select("order_id", "line_no").distinct()
matched = cr.join(
    okeys, (cr.order_id == okeys.order_id) & (cr.line_no_i == okeys.line_no), "left_semi"
).count()
say(f"  corrections matching an order line = {matched:,} of {cr.count():,}")
say("  Unmatched, after trimming spaces and upper-casing order_id:")
cr2 = cr.withColumn("oid_norm", F.upper(F.trim("order_id")))
ok2 = okeys.withColumn("oid_norm", F.upper(F.trim("order_id"))).select("oid_norm", "line_no")
matched2 = cr2.join(ok2, (cr2.oid_norm == ok2.oid_norm) & (cr2.line_no_i == ok2.line_no), "left_semi").count()
say(f"  corrections matching after normalising = {matched2:,} of {cr.count():,}")
say("  order_id shapes in orders, for comparison:")
table(
    orders.groupBy("layout", shape(F.col("order_id")).alias("shape")).count().orderBy(F.desc("count")),
    max_rows=10,
)

# ---------------------------------------------------------------- write out
with open(OUT_PATH, "w", encoding="utf-8") as fh:
    fh.write("\n".join(_lines) + "\n")
say("")
say(f"Written to {OUT_PATH}")
spark.stop()
