"""
Create the curated Iceberg tables if they do not exist yet. Safe to run again.

Initial layout: events and order lines partitioned by MONTH of their own time stamp;
small tables unpartitioned. evolve_tables.py then switches new writes to days (ADR-002).

    docker compose exec spark spark-submit /home/jovyan/work/jobs/create_tables.py --copy dev
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402

DDL = [
    f"CREATE NAMESPACE IF NOT EXISTS {K.NS}",
    f"""CREATE TABLE IF NOT EXISTS {K.T_PRODUCTS} (
        product_id INT, product_name STRING, category STRING, subcategory STRING,
        brand STRING, list_price_ghs DECIMAL(12,2), launched_on DATE)
        USING iceberg""",
    f"""CREATE TABLE IF NOT EXISTS {K.T_PROMOTIONS} (
        promo_code STRING, promo_name STRING, category STRING, hero_product_id INT,
        discount_pct INT, starts_at TIMESTAMP, ends_at TIMESTAMP, is_month_end BOOLEAN)
        USING iceberg""",
    f"""CREATE TABLE IF NOT EXISTS {K.T_ORDER_LINES} (
        order_id STRING, line_no INT, customer_id BIGINT, product_id INT, quantity INT,
        unit_price_ghs DECIMAL(12,2), discount_ghs DECIMAL(12,2),
        line_value_ghs DECIMAL(14,2), net_ghs DECIMAL(14,2),
        promo_code STRING, is_free_gift BOOLEAN, order_ts TIMESTAMP, order_date DATE,
        channel STRING, city STRING, status STRING, is_sale BOOLEAN,
        exported_at TIMESTAMP, export_date DATE, source_layout STRING)
        USING iceberg
        PARTITIONED BY (months(order_ts))
        TBLPROPERTIES ('format-version'='2')""",
    f"""CREATE TABLE IF NOT EXISTS {K.T_EVENTS} (
        event_id STRING, session_id STRING, customer_id BIGINT, product_id INT,
        event_type STRING, event_ts TIMESTAMP, event_date DATE, price_ghs DECIMAL(12,2),
        device STRING, city STRING, referrer STRING, order_id STRING, app_version STRING,
        source_layout STRING, ingest_date DATE)
        USING iceberg
        PARTITIONED BY (months(event_ts))
        TBLPROPERTIES ('format-version'='2')""",
    f"""CREATE TABLE IF NOT EXISTS {K.T_QUARANTINE} (
        order_id STRING, line_no STRING, correct_discount_ghs STRING, reason STRING,
        raised_on STRING, quarantine_reason STRING, run_started_utc STRING)
        USING iceberg""",
    f"""CREATE TABLE IF NOT EXISTS {K.T_RECON} (
        run_started_utc STRING, copy STRING, scope STRING, source STRING, stage_no INT,
        stage STRING, rows BIGINT, delta BIGINT, reason STRING)
        USING iceberg""",
]


def main(spark, args, log):
    for stmt in DDL:
        spark.sql(stmt)
    tables = [r["tableName"] for r in spark.sql(f"SHOW TABLES IN {K.NS}").collect()]
    log.step("tables ready", tables=sorted(tables))


if __name__ == "__main__":
    K.run_job("create_tables", main)
