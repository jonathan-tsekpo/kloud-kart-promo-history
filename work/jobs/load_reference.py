"""
Load the product catalogue and the promotion calendar into Iceberg.
Small tables: every run replaces them whole (one commit each).

    docker compose exec spark spark-submit /home/jovyan/work/jobs/load_reference.py --copy dev
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402


def main(spark, args, log):
    root = K.data_root(args)

    products = K.read_products(spark, root)
    dup = products.groupBy("product_id").count().filter("count > 1").count()
    if dup:
        raise K.PipelineStop(f"{dup} product_id(s) appear more than once in the catalogue.")
    products.writeTo(K.T_PRODUCTS).overwrite(F.lit(True))
    log.step("products", rows=spark.table(K.T_PRODUCTS).count())

    promos = K.read_promotions(spark, root)
    promos.writeTo(K.T_PROMOTIONS).overwrite(F.lit(True))
    log.step("promotions", rows=spark.table(K.T_PROMOTIONS).count(),
             month_end=spark.table(K.T_PROMOTIONS).filter("is_month_end").count())


if __name__ == "__main__":
    K.run_job("load_reference", main)
