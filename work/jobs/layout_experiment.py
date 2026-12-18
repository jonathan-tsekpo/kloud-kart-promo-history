"""
File-layout experiment (lab 05A, ADR-002 + runtime_report "file-layout experiments").

Question: does filing events BY DAY actually answer Adwoa's questions faster than
the strongest rival, MONTHLY files with rows ordered by time? And what does each
layout cost for a read of the whole table?

Read-only on the real tables. It writes only a copy, in a separate namespace:
    lake.kk_lab.events_month_sorted   partitioned by months(event_ts), rows ordered
                                      by event_ts, 8 MB Parquet row groups so the
                                      min/max statistics can skip parts of a file
The real lake.kk.events (partitioned by days(event_ts)) is the other side.

Queries, each run 4 times per layout, alternating layouts (the first round counts
as cold, the median of rounds 2-4 is reported):
    Q1 Adwoa  last 90 days of the window (2026-07-03 .. 2026-09-30), views / cart adds /
              purchases by day and category
    Q2 one day  2026-09-15 by category (smallest by-day question)
    Q3 whole  purchases per month over the full two years (a whole-table read)
For each query: seconds, data files whose time range overlaps the query (what Iceberg opens),
their total size, and a check that both layouts return the same answer.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_experiment.py --copy history
Output: work/measure/layout_experiment_<start>.txt (and the usual run summary).
Clean-up afterwards (optional): DROP TABLE lake.kk_lab.events_month_sorted PURGE
"""

import datetime as dt
import os
import statistics
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402

LAB_NS = "lake.kk_lab"
T_DAY = K.T_EVENTS  # the real table, by day
T_MONTH = f"{LAB_NS}.events_month_sorted"  # the rival, written here
ROUNDS = 4
OUT_DIR = "/home/jovyan/work/measure"

# name: (time range [from, to) or None for everything, SQL)
QUERIES = {
    "Q1 last 90 days by day+category": (
        ("2026-07-03 00:00:00", "2026-10-01 00:00:00"),
        """SELECT CAST(event_ts AS DATE) AS day, category,
                  count_if(event_type = 'view') AS views,
                  count_if(event_type = 'add_to_cart') AS cart_adds,
                  count_if(event_type = 'purchase') AS purchases
           FROM {t} WHERE {f} GROUP BY 1, 2""",
    ),
    "Q2 one day by category": (
        ("2026-09-15 00:00:00", "2026-09-16 00:00:00"),
        """SELECT category, count_if(event_type = 'view') AS views,
                  count_if(event_type = 'purchase') AS purchases
           FROM {t} WHERE {f} GROUP BY 1""",
    ),
    "Q3 whole table, purchases per month": (
        None,
        """SELECT date_trunc('month', event_ts) AS month, count(*) AS purchases
           FROM {t} WHERE {f} AND event_type = 'purchase' GROUP BY 1""",
    ),
}


def file_stats(spark, table):
    r = spark.sql(f"""SELECT count(*) n, sum(file_size_in_bytes) b, min(file_size_in_bytes) mn,
                             max(file_size_in_bytes) mx, sum(record_count) rows
                      FROM {table}.files""").collect()[0]
    return {
        "files": r["n"],
        "mb": round(r["b"] / 2**20, 1),
        "avg_mb": round(r["b"] / r["n"] / 2**20, 2),
        "min_mb": round(r["mn"] / 2**20, 2),
        "max_mb": round(r["mx"] / 2**20, 2),
        "rows": r["rows"],
    }


def where_sql(rng):
    if rng is None:
        return "true"
    return f"event_ts >= TIMESTAMP '{rng[0]}' AND event_ts < TIMESTAMP '{rng[1]}'"


def planned_files(spark, table, rng):
    """Data files a scan for this time range has to open: those whose recorded event_ts
    range [lower, upper] overlaps it. This is the same per-file min/max test Iceberg uses
    to skip files (partition pruning is a special case of it). Row groups skipped inside
    a file are not counted."""
    cond = (
        "true"
        if rng is None
        else (
            f"readable_metrics.event_ts.upper_bound >= TIMESTAMP '{rng[0]}' "
            f"AND readable_metrics.event_ts.lower_bound < TIMESTAMP '{rng[1]}'"
        )
    )
    r = spark.sql(
        f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b FROM {table}.files WHERE {cond}"
    ).collect()[0]
    return r["n"], round(r["b"] / 2**20, 1)


def build_rival(spark, log):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {LAB_NS}")
    exists = spark.sql(f"SHOW TABLES IN {LAB_NS}").filter("tableName = 'events_month_sorted'").count()
    n_src = spark.table(T_DAY).count()
    if exists and spark.table(T_MONTH).count() == n_src:
        log.step("rival already built", rows=n_src)
        return
    spark.sql(f"DROP TABLE IF EXISTS {T_MONTH} PURGE")
    spark.sql(f"""CREATE TABLE {T_MONTH} USING iceberg
                  PARTITIONED BY (months(event_ts))
                  TBLPROPERTIES ('format-version'='2',
                                 'write.parquet.row-group-size-bytes'='8388608')
                  AS SELECT * FROM {T_DAY} WHERE false""")
    spark.sql(f"ALTER TABLE {T_MONTH} WRITE ORDERED BY event_ts")  # rows ordered by time
    t0 = time.time()
    spark.sql(f"INSERT INTO {T_MONTH} SELECT * FROM {T_DAY}")
    n_new = spark.table(T_MONTH).count()
    if n_new != n_src:
        raise K.PipelineStop(f"rival copy has {n_new} rows, source {n_src}")
    log.step("rival built", seconds_write=round(time.time() - t0, 1), rows=n_new)


def main(spark, args, log):
    started = dt.datetime.now(dt.timezone.utc)
    lines = [
        f"Layout experiment  {started:%Y-%m-%d %H:%M} UTC  app {spark.sparkContext.applicationId}",
        f"day layout:   {T_DAY}",
        f"month layout: {T_MONTH} (ordered by event_ts, 8 MB row groups)",
        "",
    ]

    build_rival(spark, log)
    layouts = {"day": T_DAY, "month_sorted": T_MONTH}

    lines.append("Files per layout")
    for name, t in layouts.items():
        fs = file_stats(spark, t)
        log.step(f"files {name}", **fs)
        lines.append(
            f"  {name:13s} {fs['files']:>6,} files  {fs['mb']:>9,.1f} MB  avg {fs['avg_mb']:>7.2f} MB  "
            f"min {fs['min_mb']:.2f}  max {fs['max_mb']:.2f}  rows {fs['rows']:,}"
        )
    lines.append("")

    lines.append(
        f"{'query':38s} {'layout':13s} {'files':>6s} {'MB':>8s} {'cold s':>7s} {'warm s (rounds 2-4)':>22s} {'median':>7s}"
    )
    for q, (rng, sql) in QUERIES.items():
        where = where_sql(rng)
        times = {n: [] for n in layouts}
        answers = {}
        for _ in range(ROUNDS):
            for name, t in layouts.items():  # alternate, so neither layout always goes first
                t0 = time.time()
                rows = spark.sql(sql.format(t=t, f=where)).collect()
                times[name].append(round(time.time() - t0, 2))
                answers[name] = sorted(
                    (tuple(r) for r in rows),  # None-safe ordering
                    key=lambda t: tuple((v is None, "" if v is None else str(v)) for v in t),
                )
        same = answers["day"] == answers["month_sorted"]
        for name, t in layouts.items():
            nf, mb = planned_files(spark, t, rng)
            warm = times[name][1:]
            med = statistics.median(warm)
            log.step(
                f"{q} | {name}",
                files=nf,
                mb=mb,
                cold_s=times[name][0],
                warm_s=warm,
                median_s=med,
                same_answer=same,
                result_rows=len(answers[name]),
            )
            lines.append(
                f"{q:38s} {name:13s} {nf:>6,} {mb:>8,.1f} {times[name][0]:>7.2f} "
                f"{', '.join(f'{x:.2f}' for x in warm):>22s} {med:>7.2f}"
            )
        lines.append(f"{'':38s} same answer on both layouts: {same}  ({len(answers['day'])} result rows)")
    lines += [
        "",
        "files/MB = data files whose recorded event_ts range overlaps the query (what Iceberg",
        "has to open); row groups skipped inside a file are not counted.",
        "Cold = first round; median of rounds 2-4 reported.",
    ]

    os.makedirs(OUT_DIR, exist_ok=True)
    path = f"{OUT_DIR}/layout_experiment_{started:%Y%m%dT%H%M%SZ}.txt"
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    log.step("written", path=path)


if __name__ == "__main__":
    K.run_job("layout_experiment", main)
