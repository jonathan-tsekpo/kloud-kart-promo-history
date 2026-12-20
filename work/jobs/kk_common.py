"""
Shared code for the Kloud Kart batch pipeline (lab 05A).

Every rule here comes from data_findings.md (F-xx numbers in comments).
Jobs import this module; nothing here writes data on its own.
"""

import argparse
import datetime as dt
import glob
import json
import os
import re
import sys
import time

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ------------------------------------------------------------------ constants
DATA_ROOT = "/home/jovyan/data"  # generator output (read-only evidence)
RUNS_DIR = "/home/jovyan/work/runs"  # run summaries (did the run finish?)
# Iceberg catalog "lake", namespace "kk". KK_NAMESPACE lets a scale test (e.g. the 2x copy)
# write to its own tables (kk_x2) without touching the real ones. Default: kk.
_NS_NAME = os.environ.get("KK_NAMESPACE") or "kk"
if not re.fullmatch(r"kk(_[a-z0-9]+)?", _NS_NAME):
    sys.exit(f"KK_NAMESPACE must be kk or kk_<letters/digits>, got {_NS_NAME!r}")
NS = f"lake.{_NS_NAME}"

T_PRODUCTS = f"{NS}.products"
T_PROMOTIONS = f"{NS}.promotions"
T_ORDER_LINES = f"{NS}.order_lines"
T_EVENTS = f"{NS}.events"
T_QUARANTINE = f"{NS}.corrections_quarantine"
T_PROMO_PERF = f"{NS}.promo_performance"
T_RECON = f"{NS}.reconciliation"

WINDOW_START = "2024-10-01"  # history window (brief), inclusive
WINDOW_END_EXCL = "2026-10-01"  # exclusive
OUTAGE_DAYS = ["2025-07-12", "2025-07-13"]  # F-08: excluded from comparison days
AUDIT_TAG_DAYS = 730  # improvement: correction tags kept 2 years
# F-02 (measured by work/diagnosis/05_generator_check.py, G1): app orders
# exported between these recorded times are stamped exactly 1 hour late (purchase-to-order
# gap 60.7 min for 100% of app orders 2025-03 .. 2026-04; 0.7 min everywhere else).
CLOCK_FIX_CHANNEL = "app"
CLOCK_FIX_FROM = "2025-03-01 01:00:00"  # recorded time, inclusive
CLOCK_FIX_UNTIL = "2026-05-01 01:00:00"  # recorded time, exclusive
# F-01: one bulk buyer (20-200 units a line; nobody else above 5 at the 99th percentile).
# Lines with at least this many units stay in the tables but are left out of promotion lift.
BULK_QTY = 20
LATE_DAYS = 7  # F-09: events arrive at most 7 days late
UNMATCHED_STOP_PCT = 1.0  # F-14: stop if > 1% of corrections unusable
MONTH_END_DAYS = 5  # F-07: last 5 days of a month carry pending orders
BASELINE_DAYS = 4  # baseline = 4 nearest earlier ordinary days
BASELINE_LOOKBACK = 30  # look at most 30 days back for them

EVENT_TYPE_MAP = {"page_view": "view", "cart_add": "add_to_cart"}  # F-06
KNOWN_EVENT_TYPES = ["view", "add_to_cart", "purchase", "search", "wishlist"]
FREE_GIFT_CODE = "FREEGIFT"

# ------------------------------------------------------------------ schemas
# One explicit schema per source and layout (from work/diagnosis/00_inventory).
# EXPECTED_ARROW is what every raw file must look like, column for column;
# anything else stops the run: a changed column must fail loudly.
CLICK_OLD = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("session_id", T.StringType()),
        T.StructField("customer_id", T.LongType()),
        T.StructField("product_id", T.IntegerType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("event_ts", T.TimestampNTZType()),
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
        T.StructField("event_ts", T.TimestampType()),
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


ORDERS_OLD = orders_schema(T.LongType())
ORDERS_NEW = orders_schema(T.StringType())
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
PROMO_COLS = [
    "promo_code",
    "promo_name",
    "category",
    "hero_product_id",
    "discount_pct",
    "starts_at_local",
    "ends_at_local",
]
CORR_COLS = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]


def _csv_schema(cols):
    # All strings on purpose: a value that does not parse becomes a counted
    # problem, not a silent null.
    return T.StructType(
        [T.StructField(c, T.StringType()) for c in cols] + [T.StructField("_corrupt", T.StringType())]
    )


PROMOS_CSV = _csv_schema(PROMO_COLS)
CORR_CSV = _csv_schema(CORR_COLS)

# Arrow type strings exactly as the generator writes them (00_inventory).
EXPECTED_ARROW = {
    "click_old": [
        ("event_id", "string"),
        ("session_id", "string"),
        ("customer_id", "int64"),
        ("product_id", "int32"),
        ("event_type", "string"),
        ("event_ts", "timestamp[us]"),
        ("price_ghs", "double"),
        ("device", "string"),
        ("city", "string"),
        ("referrer", "string"),
        ("order_id", "string"),
    ],
    "click_new": [
        ("event_id", "string"),
        ("session_id", "string"),
        ("customer_id", "int64"),
        ("product_id", "int32"),
        ("event_type", "string"),
        ("event_ts", "timestamp[us, tz=UTC]"),
        ("price_pesewas", "int64"),
        ("device", "string"),
        ("city", "string"),
        ("referrer", "string"),
        ("order_id", "string"),
        ("app_version", "string"),
    ],
}
_ORDER_COMMON = [
    ("order_id", "string"),
    ("line_no", "int32"),
    None,
    ("product_id", "int32"),
    ("quantity", "int32"),
    ("unit_price_ghs", "decimal128(12, 2)"),
    ("discount_ghs", "decimal128(12, 2)"),
    ("promo_code", "string"),
    ("order_ts", "timestamp[us]"),
    ("channel", "string"),
    ("city", "string"),
    ("status", "string"),
    ("exported_at", "timestamp[us]"),
]
EXPECTED_ARROW["orders_old"] = [c if c else ("customer_id", "int64") for c in _ORDER_COMMON]
EXPECTED_ARROW["orders_new"] = [c if c else ("customer_id", "string") for c in _ORDER_COMMON]
EXPECTED_ARROW["products"] = [
    ("product_id", "int32"),
    ("product_name", "string"),
    ("category", "string"),
    ("subcategory", "string"),
    ("brand", "string"),
    ("list_price_ghs", "decimal128(12, 2)"),
    ("launched_on", "date32[day]"),
]
EXPECTED_CSV_HEADER = {"promotions": PROMO_COLS, "corrections": CORR_COLS}


class PipelineStop(Exception):
    """Raised when the input is not what the pipeline was built for. Loud on purpose."""


# ------------------------------------------------------------------ arguments / session
def parse_args(argv=None, description=""):
    p = argparse.ArgumentParser(description=description)
    p.add_argument(
        "--copy",
        default=os.environ.get("KK_COPY", "history"),
        help="generator copy to read: dev or history (default history)",
    )
    p.add_argument("--month", default=None, help="reprocess one month only, YYYY-MM (default: everything)")
    p.add_argument("--deep", action="store_true", help="reconcile: also run key-by-key anti-joins (slower)")
    p.add_argument(
        "--orphan-hours",
        type=float,
        default=24.0,
        help="maintain: delete orphan files older than this many hours",
    )
    p.add_argument(
        "--conf",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="tuning experiments: a Spark SQL setting for this run only (repeatable), "
        "e.g. --conf spark.sql.shuffle.partitions=32",
    )
    p.add_argument(
        "--no-prune",
        action="store_true",
        help="tuning experiments: keep every event column through the shuffle (the 'before' version)",
    )
    p.add_argument(
        "--expire-days",
        type=float,
        default=7.0,
        help="maintain: expire snapshots older than this many days (default 7)",
    )
    p.add_argument(
        "--retain-last",
        type=int,
        default=10,
        help="maintain: always keep at least this many snapshots (default 10)",
    )
    p.add_argument(
        "--tag", default=None, help="audit_corrections: the 'before' tag to report on (default: the newest)"
    )
    p.add_argument(
        "--max-unusable-pct",
        type=float,
        default=UNMATCHED_STOP_PCT,
        help="corrections: stop if more than this %% cannot be applied (default 1). "
        "Only raise it for the dev sample, whose 5 odd rows are 14%% of 35.",
    )
    args = p.parse_args(argv)
    if args.month:
        try:
            dt.datetime.strptime(args.month, "%Y-%m")
        except ValueError:
            raise PipelineStop(f"--month must look like 2025-11, got {args.month!r}")
    return args


def get_spark(app_name):
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")  # Ghana is UTC all year
        # Tuning H2 (runtime_report.md): list the ~9,200 small clickstream files in
        # 16 tasks instead of one task per file. --conf can still override it.
        .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def file_fingerprint(path):
    """sha256 of a small source file, to tell whether it changed since the last load."""
    import hashlib

    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def table_property(spark, table, key):
    for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect():
        if r["key"] == key:
            return r["value"]
    return None


def data_root(args):
    root = f"{DATA_ROOT}/{args.copy}"
    if not os.path.isdir(root):
        raise PipelineStop(f"No generator output at {root}")
    return root


def month_bounds(month):
    """'2025-11' -> ('2025-11-01', '2025-12-01') as strings (end exclusive)."""
    y, m = (int(x) for x in month.split("-"))
    start = dt.date(y, m, 1)
    end = dt.date(y + (m == 12), m % 12 + 1, 1)
    return start.isoformat(), end.isoformat()


def ts_range(col, start, end_excl):
    return (F.col(col) >= F.lit(start).cast("timestamp")) & (F.col(col) < F.lit(end_excl).cast("timestamp"))


# ------------------------------------------------------------------ schema checks (loud)
def _arrow_cols(path):
    return [(f.name, str(f.type)) for f in pq.read_schema(path)]


def check_parquet_files(files, allowed):
    """Every file must match one of the allowed layouts exactly. Returns {layout: [files]}."""
    out = {name: [] for name in allowed}
    bad = []
    for f in files:
        cols = _arrow_cols(f)
        for name in allowed:
            if cols == EXPECTED_ARROW[name]:
                out[name].append(f)
                break
        else:
            bad.append((f, cols))
    if bad:
        f, cols = bad[0]
        expected = " OR ".join(str(EXPECTED_ARROW[n]) for n in allowed)
        raise PipelineStop(
            f"{len(bad)} file(s) do not match any known layout. First: {f}\n"
            f"  found:    {cols}\n  expected: {expected}\n"
            "Nothing was written. Check what changed in the export before re-running."
        )
    return out


def check_csv_header(path, kind):
    with open(path, encoding="utf-8") as fh:
        header = fh.readline().strip().split(",")
    if header != EXPECTED_CSV_HEADER[kind]:
        raise PipelineStop(
            f"{path}: header {header} != expected {EXPECTED_CSV_HEADER[kind]}. Nothing was written."
        )


# ------------------------------------------------------------------ readers + normalisation
def read_products(spark, root):
    path = f"{root}/reference/products.parquet"
    check_parquet_files([path], ["products"])
    return spark.read.schema(PRODUCTS).parquet(path)


def read_promotions(spark, root):
    path = f"{root}/reference/promotions.csv"
    check_csv_header(path, "promotions")
    raw = (
        spark.read.schema(PROMOS_CSV)
        .option("header", True)
        .option("columnNameOfCorruptRecord", "_corrupt")
        .csv(path)
        .cache()
    )
    df = raw.select(
        "promo_code",
        "promo_name",
        "category",
        F.expr("try_cast(hero_product_id as int)").alias("hero_product_id"),
        F.expr("try_cast(discount_pct as int)").alias("discount_pct"),
        # "local" time = Ghana = UTC (data_findings, Looked wrong)
        F.expr("try_cast(starts_at_local as timestamp)").alias("starts_at"),
        F.expr("try_cast(ends_at_local as timestamp)").alias("ends_at"),
        "_corrupt",
    )
    bad = df.filter(
        F.col("_corrupt").isNotNull()
        | F.col("starts_at").isNull()
        | F.col("ends_at").isNull()
        | (F.col("ends_at") <= F.col("starts_at"))
        | F.col("discount_pct").isNull()
    ).count()
    if bad:
        raise PipelineStop(f"{bad} promotion row(s) do not parse or end before they start.")
    return df.drop("_corrupt").withColumn(
        "is_month_end",  # F-07: window in a month's last 5 days -> contains pending orders
        F.datediff(F.last_day(F.to_date("starts_at")), F.to_date("starts_at")) < MONTH_END_DAYS,
    )


def read_order_lines(spark, root):
    """All raw order lines, both layouts, unified. No rows dropped here."""
    files = sorted(glob.glob(f"{root}/orders/*/*.parquet"))
    if not files:
        raise PipelineStop(f"No order files under {root}/orders")
    lay = check_parquet_files(files, ["orders_old", "orders_new"])
    parts = []
    if lay["orders_old"]:
        parts.append(
            spark.read.schema(ORDERS_OLD)
            .parquet(*lay["orders_old"])
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("source_layout", F.lit("old"))
        )
    if lay["orders_new"]:
        parts.append(
            spark.read.schema(ORDERS_NEW)
            .parquet(*lay["orders_new"])
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("source_layout", F.lit("new"))
            # F-10: "C1234567" -> 1234567
            .withColumn("customer_id", F.expr("try_cast(regexp_replace(customer_id, '^C', '') as bigint)"))
        )
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)
    return df


def app_clock_fixed(ts="order_ts"):
    """F-02: the order time with the app gateway's 1-hour lag taken off. One definition,
    used by the loader AND the reconciliation, so a month means the same rows in both."""
    return F.when(
        (F.col("channel") == CLOCK_FIX_CHANNEL)
        & (F.col(ts) >= F.lit(CLOCK_FIX_FROM).cast("timestamp"))
        & (F.col(ts) < F.lit(CLOCK_FIX_UNTIL).cast("timestamp")),
        F.col(ts) - F.expr("INTERVAL 1 HOUR"),
    ).otherwise(F.col(ts))


def clean_order_lines(raw, products=None):
    """Apply the decided rules: latest export wins (F-03), window filter, derived columns.
    products (product_id, category) fills the category column (mid-lab change); without it
    category is null. Correction columns start empty; apply_corrections.py fills them."""
    from pyspark.sql import Window

    w = Window.partitionBy("order_id", "line_no").orderBy(F.desc("exported_at"), F.desc("source_file"))
    return (
        raw.withColumn("_rk", F.row_number().over(w))
        .filter(F.col("_rk") == 1)
        .drop("_rk")
        .withColumn("order_ts", F.col("order_ts").cast("timestamp"))
        .withColumn("order_ts_exported", F.col("order_ts"))  # as exported
        .withColumn("order_ts", app_clock_fixed())  # F-02 clock fix
        .withColumn("exported_at", F.col("exported_at").cast("timestamp"))
        .filter(ts_range("order_ts", WINDOW_START, WINDOW_END_EXCL))
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn("export_date", F.to_date(F.regexp_extract("source_file", r"export_date=([0-9-]+)", 1)))
        .withColumn(
            "line_value_ghs", (F.col("quantity") * F.col("unit_price_ghs")).cast(T.DecimalType(14, 2))
        )
        .withColumn("net_ghs", (F.col("line_value_ghs") - F.col("discount_ghs")).cast(T.DecimalType(14, 2)))
        .withColumn("is_free_gift", F.coalesce(F.col("promo_code") == FREE_GIFT_CODE, F.lit(False)))
        .withColumn("is_sale", F.col("status") == "delivered")  # F-07
        .transform(lambda df: _with_category(df, products))
        .withColumn("correction_reason", F.lit(None).cast("string"))
        .withColumn("correction_raised_on", F.lit(None).cast("date"))
        .select(
            "order_id",
            "line_no",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            "line_value_ghs",
            "net_ghs",
            "promo_code",
            "is_free_gift",
            "order_ts",
            "order_date",
            "channel",
            "city",
            "status",
            "is_sale",
            "exported_at",
            "export_date",
            "source_layout",
            "category",
            "correction_reason",
            "correction_raised_on",
            "order_ts_exported",
        )
    )


def _with_category(df, products):
    """Add the product's category (null for products not in the catalogue / no product)."""
    if products is None:
        return df.withColumn("category", F.lit(None).cast("string"))
    cats = F.broadcast(products.select("product_id", "category"))
    return df.join(cats, "product_id", "left")


def event_files(root, month=None):
    """Old layout is filed by event month; new layout by arrival (ingest) date."""
    old = sorted(glob.glob(f"{root}/clickstream/year=*/month=*/*.parquet"))
    new = sorted(glob.glob(f"{root}/clickstream/ingest_date=*/*.parquet"))
    if month:
        start, end = month_bounds(month)
        s = dt.date.fromisoformat(start)
        # old: the month's folder plus its neighbours (events are filtered by time later)
        keep = {
            (s - dt.timedelta(days=1)).strftime("year=%Y/month=%m"),
            s.strftime("year=%Y/month=%m"),
            dt.date.fromisoformat(end).strftime("year=%Y/month=%m"),
        }
        old = [f for f in old if any(k in f for k in keep)]
        # new: arrivals from the month start to month end + 7 days (F-09)
        last = (dt.date.fromisoformat(end) + dt.timedelta(days=LATE_DAYS - 1)).isoformat()

        def ingest(f):
            return f.split("ingest_date=")[1][:10]

        new = [f for f in new if start <= ingest(f) <= last]
    return old, new


def read_events(spark, root, month=None):
    """All raw events in scope, both layouts, unified to one shape. No rows dropped here."""
    old, new = event_files(root, month)
    lay = check_parquet_files(old + new, ["click_old", "click_new"])
    if sorted(lay["click_old"]) != old or sorted(lay["click_new"]) != new:
        raise PipelineStop("A clickstream file is in the wrong folder for its layout.")
    cols = [
        "event_id",
        "session_id",
        "customer_id",
        "product_id",
        "event_type",
        "event_ts",
        "price_ghs",
        "device",
        "city",
        "referrer",
        "order_id",
        "app_version",
        "source_layout",
        "ingest_date",
        "source_file",
    ]
    parts = []
    if old:
        parts.append(
            spark.read.schema(CLICK_OLD)
            .parquet(*old)
            .withColumn("source_file", F.col("_metadata.file_path"))
            .withColumn("event_ts", F.col("event_ts").cast("timestamp"))  # UTC wall clock
            .withColumn("price_ghs", F.round(F.col("price_ghs"), 2).cast(T.DecimalType(12, 2)))
            .withColumn("app_version", F.lit(None).cast("string"))
            .withColumn("source_layout", F.lit("old"))
            .withColumn("ingest_date", F.lit(None).cast("date"))
            .select(*cols)
        )
    if new:
        parts.append(
            spark.read.schema(CLICK_NEW)
            .parquet(*new)
            .withColumn("source_file", F.col("_metadata.file_path"))
            # F-12: pesewas -> cedis
            .withColumn("price_ghs", (F.col("price_pesewas") / 100).cast(T.DecimalType(12, 2)))
            .withColumn("source_layout", F.lit("new"))
            .withColumn(
                "ingest_date",
                F.to_date(F.regexp_extract("source_file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)),
            )
            .select(*cols)
        )
    if not parts:
        raise PipelineStop("No clickstream files in scope.")
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)
    # F-06: one set of event names
    mapping = F.create_map(*[F.lit(x) for kv in EVENT_TYPE_MAP.items() for x in kv])
    df = df.withColumn("event_type", F.coalesce(mapping[F.col("event_type")], F.col("event_type")))
    # F-11: customer 0 means "not logged in", same as an empty id
    df = df.withColumn(
        "customer_id", F.when(F.col("customer_id") == 0, F.lit(None)).otherwise(F.col("customer_id"))
    )
    return df


def check_event_types(df):
    unknown = (
        df.select("event_type").distinct().filter(~F.col("event_type").isin(KNOWN_EVENT_TYPES)).collect()
    )
    if unknown:
        raise PipelineStop(
            f"Unknown event types {[r[0] for r in unknown]}: "
            "a new name would silently drop out of the funnel. Nothing was written."
        )


def clean_events(raw, month=None, products=None):
    """Keep one copy per event_id (F-05), keep events inside the window (F-16) / month.
    products fills the category column (mid-lab change); search events have no product.

    One shuffle, by event day (tuning H4): the copies of a duplicated event are
    identical (data_findings F-05), so they always share a day. Moving rows by day once
    lets the duplicate check run inside each day AND leaves each day's rows together for
    the by-day table write, instead of a second full shuffle by day before writing.
    If one event_id ever appeared on two different days, both rows would survive;
    reconcile.py counts one row per event_id independently and stops the run if so."""
    from pyspark.sql import Window

    w = Window.partitionBy("event_date", "event_id").orderBy(
        F.col("ingest_date").asc_nulls_first(), F.col("source_file")
    )
    df = (
        raw.withColumn("event_date", F.to_date("event_ts"))
        .repartition("event_date")
        .withColumn("_rk", F.row_number().over(w))
        .filter(F.col("_rk") == 1)
        .drop("_rk")
        .filter(ts_range("event_ts", WINDOW_START, WINDOW_END_EXCL))
    )
    if month:
        s, e = month_bounds(month)
        df = df.filter(ts_range("event_ts", s, e))
    return df.drop("source_file").transform(lambda d: _with_category(d, products))


# ------------------------------------------------------------------ Iceberg helpers
def last_snapshot(spark, table):
    """(snapshot_id, operation, summary dict) of the table's newest snapshot."""
    r = spark.sql(
        f"SELECT snapshot_id, operation, summary FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    return (r[0]["snapshot_id"], r[0]["operation"], dict(r[0]["summary"])) if r else (None, None, {})


def overwrite_scope(df, table, month, ts_col):
    """Full run: replace every row. Month run: replace only that month's rows.
    One Iceberg commit either way, so readers see the old or the new data, never half."""
    if month:
        s, e = month_bounds(month)
        df.writeTo(table).overwrite(ts_range(ts_col, s, e))
    else:
        df.writeTo(table).overwrite(F.lit(True))


# ------------------------------------------------------------------ run summary
class RunLog:
    """Writes work/runs/<started>_<job>_<copy>_<scope>.json, status 'running' then 'ok'/'failed'."""

    def __init__(self, job, args):
        os.makedirs(RUNS_DIR, exist_ok=True)
        self.started = dt.datetime.now(dt.timezone.utc)
        scope = args.month or "all"
        self.path = f"{RUNS_DIR}/{self.started:%Y%m%dT%H%M%SZ}_{job}_{args.copy}_{scope}.json"
        self.doc = {
            "job": job,
            "copy": args.copy,
            "scope": scope,
            "started_utc": self.started.isoformat(),
            "status": "running",
            "steps": [],
        }
        self._t = time.time()
        self._write()

    def step(self, name, **info):
        now = time.time()
        self.doc["steps"].append({"step": name, "seconds": round(now - self._t, 1), **info})
        self._t = now
        print(f"[{self.doc['job']}] {name}: " + ", ".join(f"{k}={v}" for k, v in info.items()), flush=True)
        self._write()

    def finish(self, status="ok", error=None):
        self.doc["status"] = status
        self.doc["finished_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
        self.doc["total_seconds"] = round(
            (dt.datetime.now(dt.timezone.utc) - self.started).total_seconds(), 1
        )
        if error:
            self.doc["error"] = error
        self._write()
        print(
            f"[{self.doc['job']}] {status.upper()} in {self.doc['total_seconds']} s -> {self.path}",
            flush=True,
        )

    def _write(self):
        with open(self.path, "w", encoding="utf-8") as fh:
            json.dump(self.doc, fh, indent=2, default=str)


def unfinished_runs(job, copy, scope, runs_dir=RUNS_DIR, exclude=None):
    """Earlier summaries of this job, copy and scope still marked 'running' with no later 'ok' run.

    Such a run was killed or crashed (or is still running in another process). Its tables may
    hold a partial write until it is rerun: runbook section 3.
    """
    found = []
    for f in sorted(glob.glob(f"{runs_dir}/*.json")):
        if f == exclude:
            continue
        try:
            d = json.load(open(f))
        except (OSError, ValueError):
            continue
        if (d.get("job"), d.get("copy"), d.get("scope")) != (job, copy, scope):
            continue
        if d.get("status") == "running":
            found.append(os.path.basename(f))
        elif d.get("status") == "ok":
            found = []  # a later successful run of the same scope settles the earlier ones
    return found


def run_job(job_name, main, argv=None, description=""):
    """Standard wrapper: parse args, start Spark, log, exit non-zero on failure."""
    args = parse_args(argv, description)
    spark = get_spark(f"kk_{job_name}_{args.copy}_{args.month or 'all'}")
    for kv in args.conf:  # tuning experiments: one run, one setting change
        key, _, value = kv.partition("=")
        spark.conf.set(key.strip(), value.strip())
    log = RunLog(job_name, args)
    stale = unfinished_runs(job_name, args.copy, args.month or "all", exclude=log.path)
    if stale:
        log.doc["unfinished_earlier_runs"] = stale
        print(
            f"\nWARNING: earlier {job_name} run(s) for {args.copy}/{args.month or 'all'} never finished: "
            f"{', '.join(stale)}. If no other job is running, they were killed; this run replaces their "
            f"work. Afterwards clean up as in runbooks/recovery.md section 7.\n",
            file=sys.stderr,
            flush=True,
        )
    log.doc["conf"] = args.conf
    log.doc["namespace"] = NS
    log.doc["no_prune"] = bool(getattr(args, "no_prune", False))
    log.doc["spark_app_id"] = spark.sparkContext.applicationId
    try:
        main(spark, args, log)
        log.finish("ok")
    except PipelineStop as e:
        log.doc["failed_after_step"] = log.doc["steps"][-1]["step"] if log.doc["steps"] else None
        log.finish("failed", f"STOPPED: {e}")
        print(f"\nPIPELINE STOPPED ({job_name}): {e}\n", file=sys.stderr, flush=True)
        spark.stop()
        sys.exit(2)
    except Exception as e:  # noqa: BLE001 - recorded, then re-raised
        # keep the real cause (a Java error's message), not just the Python wrapper
        msg = str(e)
        log.doc["failed_after_step"] = log.doc["steps"][-1]["step"] if log.doc["steps"] else None
        log.finish("failed", (type(e).__name__ + ": " + msg)[:4000])
        spark.stop()
        raise
    spark.stop()
