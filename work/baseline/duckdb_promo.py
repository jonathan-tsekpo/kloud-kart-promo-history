"""
The single-machine alternative (decided 2026-12-16): the promotion-performance job
written for DuckDB, run on the same 2 CPU / 2 GB "laptop" as Adwoa's Pandas script.

Same job as the Spark pipeline, from the raw exports:
- both platform layouts, event names unified, duplicate events counted once (F-05, F-06)
- latest export of each order line (F-03), Finance's corrections applied as a
  replacement, unusable corrections left out (F-04, F-14, F-15)
- sales = delivered lines, free gifts excluded (F-07)
- app orders recorded 2025-03-01 01:00 .. 2026-05-01 01:00 moved back 1 hour (F-02)
- lines of 20+ units (one bulk buyer) left out of promotion metrics, counted
  separately as bulk_lines / bulk_revenue_ghs (F-01)
- window = the promotion's own hours on its category (ALL = every category);
  baseline = same hours on the 4 nearest earlier ordinary days (no promotion that day,
  not 12-13 July 2025), at most 30 days back
Output: one row per promotion, same metric names as lake.kk.promo_performance, so the
two can be compared row by row (work/jobs/compare_promo.py).

Columns are named explicitly for every source; the two layouts are read separately
(no schema merging). DuckDB may spill to disk inside the container (/tmp).

    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/baseline/run_measured.py history --job duckdb
"""

import argparse
import glob
import os
import sys
import time

sys.path.insert(0, "/home/jovyan/work/.pylib")  # where DuckDB is installed for the laptop container
import duckdb  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("dataset")
p.add_argument("--data-root", default="/home/jovyan/data")
p.add_argument("--out-dir", default="/home/jovyan/work/baseline")
p.add_argument("--memory-limit", default="1500MB", help="DuckDB's own cap, under the 2 GB container")
p.add_argument("--threads", type=int, default=2)
a = p.parse_args()
ROOT = f"{a.data_root}/{a.dataset}"
OUT = f"{a.out_dir}/duckdb_promo_{a.dataset}.csv"
T0 = time.perf_counter()
_t = T0


def step(name):
    global _t
    now = time.perf_counter()
    print(f"  {name:<44} {now - _t:7.1f} s", flush=True)
    _t = now


def files_by_customer_type(pattern):
    """Order files split by layout (old: customer_id int64, new: string), from the file footers."""
    old, new = [], []
    for f in sorted(glob.glob(pattern)):
        t = str(pq.read_schema(f).field("customer_id").type)
        (old if t == "int64" else new).append(f)
    return old, new


def sql_list(files):
    return "[" + ", ".join(f"'{f}'" for f in files) + "]"


con = duckdb.connect()
con.execute(f"SET memory_limit='{a.memory_limit}'")
con.execute(f"SET threads={a.threads}")
con.execute("SET temp_directory='/tmp/duckdb_spill'")
con.execute("SET preserve_insertion_order=false")
con.execute("SET TimeZone='UTC'")
print(
    f"DuckDB {duckdb.__version__} on {ROOT}: memory_limit={a.memory_limit}, threads={a.threads}", flush=True
)

# ---------------------------------------------------------------- reference
con.execute(f"""CREATE TABLE products AS
    SELECT CAST(product_id AS INTEGER) AS product_id, CAST(category AS VARCHAR) AS category
    FROM read_parquet('{ROOT}/reference/products.parquet')""")
con.execute(f"""CREATE TABLE promos AS
    SELECT promo_code, category, CAST(starts_at_local AS TIMESTAMP) AS starts_at,
           CAST(ends_at_local AS TIMESTAMP) AS ends_at
    FROM read_csv('{ROOT}/reference/promotions.csv', header=true, columns={{
        'promo_code':'VARCHAR','promo_name':'VARCHAR','category':'VARCHAR','hero_product_id':'VARCHAR',
        'discount_pct':'VARCHAR','starts_at_local':'VARCHAR','ends_at_local':'VARCHAR'}})""")

# windows: one row per (promotion, day used), kind promo / baseline
con.execute("""CREATE TABLE w AS
WITH p AS (
    SELECT promo_code, category AS w_category, CAST(starts_at AS DATE) AS p_date,
           starts_at - date_trunc('day', starts_at) AS tod, ends_at - starts_at AS dur
    FROM promos),
excl AS (
    SELECT DISTINCT CAST(starts_at AS DATE) AS d FROM promos
    UNION SELECT DATE '2025-07-12' UNION SELECT DATE '2025-07-13'),
cand AS (
    SELECT p.*, k, p_date - CAST(k AS INTEGER) AS w_date
    FROM p, range(1, 31) t(k)),
base AS (
    SELECT * FROM cand
    WHERE w_date >= DATE '2024-10-01' AND w_date NOT IN (SELECT d FROM excl)
    QUALIFY row_number() OVER (PARTITION BY promo_code ORDER BY k) <= 4)
SELECT promo_code, w_category, kind, w_date,
       CAST(w_date AS TIMESTAMP) + tod AS w_start, CAST(w_date AS TIMESTAMP) + tod + dur AS w_end
FROM (SELECT promo_code, w_category, 'promo' AS kind, p_date AS w_date, tod, dur FROM p
      UNION ALL
      SELECT promo_code, w_category, 'baseline', w_date, tod, dur FROM base)""")
step("reference + windows")

# ---------------------------------------------------------------- order lines
old_f, new_f = files_by_customer_type(f"{ROOT}/orders/*/*.parquet")
cols = (
    "order_id, line_no, product_id, quantity, unit_price_ghs, discount_ghs, promo_code, "
    "CASE WHEN channel = 'app' AND CAST(order_ts AS TIMESTAMP) >= TIMESTAMP '2025-03-01 01:00:00' "
    "AND CAST(order_ts AS TIMESTAMP) < TIMESTAMP '2026-05-01 01:00:00' "
    "THEN CAST(order_ts AS TIMESTAMP) - INTERVAL 1 HOUR ELSE CAST(order_ts AS TIMESTAMP) END AS order_ts, "
    "status, exported_at"
)  # F-02 clock fix
parts = [
    f"SELECT {cols} FROM read_parquet({sql_list(f)}, hive_partitioning=false)" for f in (old_f, new_f) if f
]
con.execute(f"""CREATE TABLE ol AS
    SELECT * FROM ({" UNION ALL ".join(parts)})
    WHERE order_ts >= TIMESTAMP '2024-10-01' AND order_ts < TIMESTAMP '2026-10-01'
    QUALIFY row_number() OVER (PARTITION BY order_id, line_no ORDER BY exported_at DESC) = 1""")
step("order lines: latest export")

# corrections: replace the discount; repeated identical rows once; unusable rows left out
con.execute(f"""CREATE TABLE corr AS
WITH raw AS (
    SELECT order_id, TRY_CAST(line_no AS INTEGER) AS line_no,
           TRY_CAST(correct_discount_ghs AS DECIMAL(12,2)) AS disc
    FROM read_csv('{ROOT}/corrections/finance_corrections.csv', header=true, columns={{
        'order_id':'VARCHAR','line_no':'VARCHAR','correct_discount_ghs':'VARCHAR',
        'reason':'VARCHAR','raised_on':'VARCHAR'}})),
k AS (
    SELECT order_id, line_no, min(disc) AS disc FROM raw
    WHERE order_id IS NOT NULL AND line_no IS NOT NULL AND disc IS NOT NULL AND disc >= 0
    GROUP BY order_id, line_no HAVING count(DISTINCT disc) = 1)
SELECT k.* FROM k JOIN ol USING (order_id, line_no)
WHERE k.disc <= ol.quantity * ol.unit_price_ghs""")
n_corr = con.execute("SELECT count(*) FROM corr").fetchone()[0]
con.execute("""UPDATE ol SET discount_ghs = corr.disc FROM corr
               WHERE ol.order_id = corr.order_id AND ol.line_no = corr.line_no""")
step(f"corrections applied ({n_corr:,} lines)")

con.execute("""CREATE TABLE o_day AS
SELECT w.promo_code, w.kind, w.w_date,
       count(DISTINCT CASE WHEN sale THEN ol.order_id END) AS orders,
       coalesce(sum(CASE WHEN sale THEN ol.quantity END), 0) AS units,
       coalesce(sum(CASE WHEN sale THEN ol.quantity * ol.unit_price_ghs - ol.discount_ghs END), 0) AS revenue_ghs,
       coalesce(sum(CASE WHEN sale THEN ol.discount_ghs END), 0) AS discount_ghs,
       sum(CASE WHEN ol.status = 'pending' THEN 1 ELSE 0 END) AS pending_lines,
       count(*) AS all_lines,
       sum(CASE WHEN bulk THEN 1 ELSE 0 END) AS bulk_lines,
       coalesce(sum(CASE WHEN bulk THEN ol.quantity * ol.unit_price_ghs - ol.discount_ghs END), 0) AS bulk_revenue_ghs
FROM (SELECT ol.*,
             (status = 'delivered' AND coalesce(promo_code, '') <> 'FREEGIFT' AND quantity < 20) AS sale,
             (status = 'delivered' AND coalesce(promo_code, '') <> 'FREEGIFT' AND quantity >= 20) AS bulk
      FROM ol) ol
LEFT JOIN products pr USING (product_id)
JOIN w ON CAST(ol.order_ts AS DATE) = w.w_date AND ol.order_ts >= w.w_start AND ol.order_ts < w.w_end
      AND (w.w_category = 'ALL' OR pr.category = w.w_category)
GROUP BY ALL""")
step("orders in windows")

# ---------------------------------------------------------------- events
ev_old = f"{ROOT}/clickstream/year=*/month=*/*.parquet"
ev_new = f"{ROOT}/clickstream/ingest_date=*/*.parquet"
con.execute(f"""CREATE TABLE e_day AS
WITH raw AS (
    SELECT event_id, event_type, CAST(event_ts AS TIMESTAMP) AS ts, product_id
    FROM read_parquet('{ev_old}', hive_partitioning=false)
    UNION ALL
    SELECT event_id, event_type, CAST(event_ts AS TIMESTAMP) AS ts, product_id
    FROM read_parquet('{ev_new}', hive_partitioning=false)),
hit AS (   -- keep only events inside some window first, then count each event_id once
    SELECT DISTINCT raw.event_id,
           CASE raw.event_type WHEN 'page_view' THEN 'view' WHEN 'cart_add' THEN 'add_to_cart'
                ELSE raw.event_type END AS event_type,
           w.promo_code, w.kind, w.w_date
    FROM raw
    LEFT JOIN products pr ON raw.product_id = pr.product_id
    JOIN w ON CAST(raw.ts AS DATE) = w.w_date AND raw.ts >= w.w_start AND raw.ts < w.w_end
          AND (w.w_category = 'ALL' OR pr.category = w.w_category))
SELECT promo_code, kind, w_date,
       sum(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS views,
       sum(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS add_to_cart,
       sum(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchase_events
FROM hit GROUP BY ALL""")
step("events in windows (all clickstream files)")

# ---------------------------------------------------------------- promotion table
m = [
    "orders",
    "units",
    "revenue_ghs",
    "discount_ghs",
    "pending_lines",
    "all_lines",
    "bulk_lines",
    "bulk_revenue_ghs",
    "views",
    "add_to_cart",
    "purchase_events",
]
per_day_cols = ", ".join(f"coalesce({c}, 0) AS {c}" for c in m)
promo_cols = ", ".join(f"max(CASE WHEN kind = 'promo' THEN {c} END) AS promo_{c}" for c in m)
base_cols = ", ".join(f"round(avg(CASE WHEN kind = 'baseline' THEN {c} END), 2) AS base_avg_{c}" for c in m)
lifts = ", ".join(
    f"round(CAST(promo_{c} AS DOUBLE) / nullif(base_avg_{c}, 0), 3) AS lift_{c}"
    for c in ["orders", "units", "revenue_ghs", "views", "add_to_cart"]
)
con.execute(f"""CREATE TABLE result AS
WITH per_day AS (
    SELECT w.promo_code, w.kind, w.w_date, {per_day_cols}
    FROM w LEFT JOIN o_day USING (promo_code, kind, w_date) LEFT JOIN e_day USING (promo_code, kind, w_date)),
agg AS (
    SELECT promo_code, count(CASE WHEN kind = 'baseline' THEN 1 END) AS baseline_days_used,
           {promo_cols}, {base_cols}
    FROM per_day GROUP BY promo_code)
SELECT promos.promo_code, promos.starts_at, agg.*  EXCLUDE (promo_code), {lifts}
FROM promos JOIN agg USING (promo_code) ORDER BY starts_at""")
os.makedirs(a.out_dir, exist_ok=True)
con.execute(f"COPY result TO '{OUT}' (HEADER, DELIMITER ',')")
n = con.execute("SELECT count(*) FROM result").fetchone()[0]
step(f"promotion table written ({n} rows)")
print(f"DONE in {time.perf_counter() - T0:.1f} s -> {OUT}", flush=True)
