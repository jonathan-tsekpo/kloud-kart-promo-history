"""
Shared, explicit-schema readers for the Kloud Kart exports.

Schemas are the ones 00_inventory.py found on the dev copy (2026-12-15).
Nothing here writes anywhere. Import from scripts in the same folder:

    import os, sys; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from kk_read import read_all
"""

import glob

import pyarrow.parquet as pq
from pyspark.sql import functions as F
from pyspark.sql import types as T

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
# CSVs as all-strings: values that do not parse become counted failures.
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


def read_all(spark, root):
    """Return a dict of DataFrames, one per source/layout, as raw as possible."""
    d = {}
    d["click_old"] = (
        spark.read.schema(CLICK_OLD)
        .parquet(f"{root}/clickstream/year=*/month=*")
        .withColumn("file", F.col("_metadata.file_path"))
    )
    d["click_new"] = (
        spark.read.schema(CLICK_NEW)
        .parquet(f"{root}/clickstream/ingest_date=*")
        .withColumn("file", F.col("_metadata.file_path"))
        .withColumn("ingest_date", F.to_date(F.regexp_extract("file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)))
    )
    files = sorted(glob.glob(f"{root}/orders/*/*.parquet"))
    old_f = [f for f in files if str(pq.read_schema(f).field("customer_id").type) == "int64"]
    new_f = [f for f in files if f not in old_f]
    o_old = spark.read.schema(orders_schema(T.LongType())).parquet(*old_f)
    o_new = spark.read.schema(orders_schema(T.StringType())).parquet(*new_f)
    d["orders"] = (
        o_old.withColumn("file", F.col("_metadata.file_path"))
        .withColumn("layout", F.lit("old"))
        .withColumn("customer_id", F.col("customer_id").cast("string"))
        .unionByName(
            o_new.withColumn("file", F.col("_metadata.file_path")).withColumn("layout", F.lit("new"))
        )
        .withColumn("export_date", F.regexp_extract("file", r"export_date=([0-9-]+)", 1))
    )
    d["products"] = spark.read.schema(PRODUCTS).parquet(f"{root}/reference/products.parquet")
    d["promos"] = (
        spark.read.schema(PROMOS)
        .option("header", True)
        .option("columnNameOfCorruptRecord", "_corrupt")
        .csv(f"{root}/reference/promotions.csv")
    )
    d["corr"] = (
        spark.read.schema(CORR)
        .option("header", True)
        .option("columnNameOfCorruptRecord", "_corrupt")
        .csv(f"{root}/corrections/finance_corrections.csv")
    )
    return d
