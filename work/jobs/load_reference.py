"""
Load the product catalogue and the promotion calendar into Iceberg.
Small tables: a full run replaces them whole (one commit each). A one-month run
(--month) reloads a table only if its source file changed since the last load
(sha256 kept as table property kk.source-sha256), because a month rerun should
not redo work for the whole history (decided 2026-12-16, month target).

    docker compose exec spark spark-submit /home/jovyan/work/jobs/load_reference.py --copy dev
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

FP_KEY = "kk.source-sha256"


def unchanged(spark, args, table, path):
    """True only on a month run when the table was last loaded from this exact file."""
    return bool(args.month) and K.table_property(spark, table, FP_KEY) == K.file_fingerprint(path)


def remember(spark, table, path):
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{FP_KEY}'='{K.file_fingerprint(path)}')")


def main(spark, args, log):
    root = K.data_root(args)
    p_path = f"{root}/reference/products.parquet"
    c_path = f"{root}/reference/promotions.csv"

    if unchanged(spark, args, K.T_PRODUCTS, p_path):
        log.step("products", skipped="source file unchanged since last load")
    else:
        products = K.read_products(spark, root)
        dup = products.groupBy("product_id").count().filter("count > 1").count()
        if dup:
            raise K.PipelineStop(f"{dup} product_id(s) appear more than once in the catalogue.")
        products.writeTo(K.T_PRODUCTS).overwrite(F.lit(True))
        remember(spark, K.T_PRODUCTS, p_path)
        log.step("products", rows=spark.table(K.T_PRODUCTS).count())

    if unchanged(spark, args, K.T_PROMOTIONS, c_path):
        log.step("promotions", skipped="source file unchanged since last load")
    else:
        promos = K.read_promotions(spark, root)
        promos.writeTo(K.T_PROMOTIONS).overwrite(F.lit(True))
        remember(spark, K.T_PROMOTIONS, c_path)
        log.step(
            "promotions",
            rows=spark.table(K.T_PROMOTIONS).count(),
            month_end=spark.table(K.T_PROMOTIONS).filter("is_month_end").count(),
        )


if __name__ == "__main__":
    K.run_job("load_reference", main)
