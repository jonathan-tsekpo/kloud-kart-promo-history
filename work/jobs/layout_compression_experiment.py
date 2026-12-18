"""
File-layout experiment 2 (lab 05A): compression and small files, plus table
maintenance with its effect shown (ADR-002, runtime_report "file-layout experiments",
rubric: "compaction, snapshot expiry and orphan clean-up run with their effect shown").

Questions
1. Compression: does the codec change how many bytes a query reads and how long it takes?
2. Small files: what does the same data cost to read when each day is split into many
   small files (what frequent small appends produce, e.g. the live feed in 5B)?
3. Maintenance: does compaction fix it, what does snapshot expiry free on disk, and does
   orphan clean-up remove a file that no snapshot points to?

Read-only on the real tables. It copies the LAST 90 DAYS of lake.kk.events
(2026-07-03 .. 2026-09-30, Adwoa's question) into the test namespace lake.kk_lab,
partitioned by day like the real table, five times:
    ev90_zstd     one file per day, zstd         (what the real tables use: see "codec" in the output)
    ev90_snappy   one file per day, snappy
    ev90_gzip     one file per day, gzip
    ev90_none     one file per day, uncompressed
    ev90_small    zstd, rows spread over 40 tasks -> about 40 small files per day
Then, on ev90_small only: compaction (rewrite_data_files), snapshot expiry (keep the last
1), and orphan clean-up on one SIMULATED orphan (a copy of one of its own data files,
dated two days back, standing in for what a killed write leaves behind).

Queries (each copy, 4 rounds, copies alternated; round 1 = cold, median of rounds 2-4):
    Q1 Adwoa   views / cart adds / purchases by day and category, all 90 days (3 columns)
    Q2 one day 2026-09-15 by category
    Q3 every column, every row (count + checksum: also proves the copies hold the same rows)
For each: seconds; data files and MB the table plans to open; and the bytes Spark actually
read, from the live Spark UI of this run (stage "input" metric).

    docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_compression_experiment.py --copy history
Output: work/measure/layout_compression_<start>.txt (and the usual run summary in work/runs/).
Takes about 15-20 minutes. Stop the history server first (it slows timed runs).
Clean-up afterwards (optional): DROP TABLE lake.kk_lab.ev90_<name> PURGE for each copy.
"""

import datetime as dt
import json
import os
import shutil
import statistics
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

LAB_NS = "lake.kk_lab"
SRC = K.T_EVENTS
RANGE = ("2026-07-03 00:00:00", "2026-10-01 00:00:00")  # last 90 days of the window
ROUNDS = 4
SMALL_TASKS = 40  # files per day in the small-files copy
OUT_DIR = "/home/jovyan/work/measure"

COPIES = {  # name: (codec, small files?)
    "ev90_zstd": ("zstd", False),
    "ev90_snappy": ("snappy", False),
    "ev90_gzip": ("gzip", False),
    "ev90_none": ("uncompressed", False),
    "ev90_small": ("zstd", True),
}

QUERIES = {
    "Q1 90 days by day+category": (
        RANGE,
        """SELECT CAST(event_ts AS DATE) AS day, category,
                  count_if(event_type = 'view') AS views,
                  count_if(event_type = 'add_to_cart') AS cart_adds,
                  count_if(event_type = 'purchase') AS purchases
           FROM {t} GROUP BY 1, 2""",
    ),
    "Q2 one day by category": (
        ("2026-09-15 00:00:00", "2026-09-16 00:00:00"),
        """SELECT category, count_if(event_type = 'view') AS views,
                  count_if(event_type = 'purchase') AS purchases
           FROM {t} WHERE event_ts >= TIMESTAMP '2026-09-15 00:00:00'
                      AND event_ts <  TIMESTAMP '2026-09-16 00:00:00'
           GROUP BY 1""",
    ),
    "Q3 every column, every row": (
        RANGE,
        """SELECT count(*) AS n_rows, sum(CAST(xxhash64(*) AS DECIMAL(38,0))) AS checksum
           FROM {t}""",
    ),
}


# ------------------------------------------------------------------ evidence helpers
class SparkInput:
    """Bytes actually read by a query = sum of 'input' over the stages it ran, from this
    run's own Spark UI (the REST API behind the Stages page). None if the UI is not reachable."""

    def __init__(self, spark):
        sc = spark.sparkContext
        self.base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"

    def _stages(self):
        try:
            with urllib.request.urlopen(self.base, timeout=10) as r:
                return {(s["stageId"], s["attemptId"]): s for s in json.load(r)}
        except Exception:  # noqa: BLE001 - evidence is optional, the timing is not
            return None

    def snapshot(self):
        return self._stages()

    def read_since(self, before):
        if before is None:
            return None
        total, last = None, None
        for _ in range(10):  # the UI catches up a moment after collect()
            now = self._stages()
            if now is None:
                return None
            new = [s for k, s in now.items() if k not in before]
            if new and all(s.get("status") in ("COMPLETE", "SKIPPED", "FAILED") for s in new):
                total = sum(s.get("inputBytes", 0) for s in new)
                if total == last:
                    return total
                last = total
            time.sleep(0.5)
        return total


def where_overlaps(rng):
    return (
        f"readable_metrics.event_ts.upper_bound >= TIMESTAMP '{rng[0]}' "
        f"AND readable_metrics.event_ts.lower_bound < TIMESTAMP '{rng[1]}'"
    )


def file_stats(spark, t, rng=None):
    cond = "true" if rng is None else where_overlaps(rng)
    r = spark.sql(
        f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b FROM {t}.files WHERE {cond}"
    ).first()
    return r["n"], r["b"]


def table_dir(spark, t):
    p = spark.sql(f"SELECT file_path FROM {t}.files LIMIT 1").first()["file_path"]
    p = p.replace("file:", "", 1)
    return p.split("/data/")[0]


def on_disk(spark, t):
    """Every file under the table's data folder, whether a snapshot still points to it or not."""
    n, b = 0, 0
    for root, _, files in os.walk(os.path.join(table_dir(spark, t), "data")):
        for f in files:
            n += 1
            b += os.path.getsize(os.path.join(root, f))
    return n, b


def actual_codec(spark, t):
    p = spark.sql(f"SELECT file_path FROM {t}.files LIMIT 1").first()["file_path"].replace("file:", "", 1)
    return pq.ParquetFile(p).metadata.row_group(0).column(0).compression


def mb(b):
    return round(b / 2**20, 1)


# ------------------------------------------------------------------ build the copies
def build_copy(spark, name, codec, small, log):
    t = f"{LAB_NS}.{name}"
    spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
    spark.sql(f"""CREATE TABLE {t} USING iceberg PARTITIONED BY (days(event_ts))
                  TBLPROPERTIES ('format-version'='2',
                                 'write.parquet.compression-codec'='{codec}',
                                 'write.distribution-mode'='{"none" if small else "hash"}',
                                 'write.spark.fanout.enabled'='true')
                  AS SELECT * FROM {SRC} WHERE false""")
    src = (
        f"SELECT {'/*+ REPARTITION(' + str(SMALL_TASKS) + ') */ ' if small else ''}* FROM {SRC} "
        f"WHERE event_ts >= TIMESTAMP '{RANGE[0]}' AND event_ts < TIMESTAMP '{RANGE[1]}'"
    )
    t0 = time.time()
    spark.sql(f"INSERT INTO {t} {src}")
    secs = round(time.time() - t0, 1)
    n, b = file_stats(spark, t)
    info = {
        "codec_property": codec,
        "codec_in_files": actual_codec(spark, t),
        "write_s": secs,
        "files": n,
        "mb": mb(b),
        "avg_mb": round(b / n / 2**20, 3) if n else 0,
        "rows": spark.table(t).count(),
    }
    log.step(f"built {name}", **info)
    return t, info


# ------------------------------------------------------------------ timed queries
def run_queries(spark, tables, ui, log, label):
    """tables: {name: table}. Returns result lines and whether every copy gave the same answers."""
    lines = [
        f"{'query':28s} {'copy':18s} {'files':>6s} {'MB planned':>10s} {'MB read':>8s} "
        f"{'cold s':>7s} {'warm s (2-4)':>18s} {'median':>7s}"
    ]
    all_same = True
    for q, (rng, sql) in QUERIES.items():
        times = {n: [] for n in tables}
        read = {n: [] for n in tables}
        answers = {}
        for _ in range(ROUNDS):
            for name, t in tables.items():  # alternate copies so none always goes first
                before = ui.snapshot()
                t0 = time.time()
                rows = spark.sql(sql.format(t=t)).collect()
                times[name].append(round(time.time() - t0, 2))
                read[name].append(ui.read_since(before))
                answers[name] = sorted((tuple(str(v) for v in r) for r in rows))
        same = len({tuple(a) for a in answers.values()}) == 1
        all_same = all_same and same
        for name, t in tables.items():
            nf, b = file_stats(spark, t, rng)
            warm = times[name][1:]
            med = statistics.median(warm)
            got = [x for x in read[name][1:] if x is not None]
            mb_read = mb(statistics.median(got)) if got else None
            log.step(
                f"{label} {q} | {name}",
                files=nf,
                mb_planned=mb(b),
                mb_read=mb_read,
                cold_s=times[name][0],
                warm_s=warm,
                median_s=med,
                same_answer=same,
            )
            lines.append(
                f"{q:28s} {name:18s} {nf:>6,} {mb(b):>10,.1f} "
                f"{'n/a' if mb_read is None else f'{mb_read:,.1f}':>8s} {times[name][0]:>7.2f} "
                f"{', '.join(f'{x:.2f}' for x in warm):>18s} {med:>7.2f}"
            )
        lines.append(f"{'':28s} same answer on every copy: {same}")
    return lines, all_same


# ------------------------------------------------------------------ maintenance with effect
def table_state(spark, t):
    n, b = file_stats(spark, t)
    dn, db = on_disk(spark, t)
    snaps = spark.sql(f"SELECT count(*) n FROM {t}.snapshots").first()["n"]
    return {
        "files_in_table": n,
        "mb_in_table": mb(b),
        "files_on_disk": dn,
        "mb_on_disk": mb(db),
        "snapshots": snaps,
    }


def fmt_state(s):
    return (
        f"{s['files_in_table']:>6,} files in the table ({s['mb_in_table']:,.1f} MB) | "
        f"{s['files_on_disk']:>6,} files on disk ({s['mb_on_disk']:,.1f} MB) | {s['snapshots']} snapshots"
    )


def maintain_small(spark, t, log):
    ident = t.split(".", 1)[1]
    out = ["Maintenance on ev90_small (the effect of each step)"]
    s0 = table_state(spark, t)
    log.step("small before maintenance", **s0)
    out.append(f"  before                 {fmt_state(s0)}")

    t0 = time.time()
    r = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{ident}')").first()
    s1 = table_state(spark, t)
    log.step(
        "small compacted",
        rewritten=r["rewritten_data_files_count"],
        added=r["added_data_files_count"],
        seconds=round(time.time() - t0, 1),
        **s1,
    )
    out.append(
        f"  after compaction       {fmt_state(s1)}   "
        f"(rewrote {r['rewritten_data_files_count']:,} files into {r['added_data_files_count']:,}, "
        f"{time.time() - t0:.1f} s; the old files stay on disk for time travel)"
    )

    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    r = spark.sql(
        f"CALL lake.system.expire_snapshots(table => '{ident}', "
        f"older_than => TIMESTAMP '{now}', retain_last => 1)"
    ).first()
    s2 = table_state(spark, t)
    log.step("small snapshots expired", deleted_data_files=r["deleted_data_files_count"], **s2)
    out.append(
        f"  after snapshot expiry  {fmt_state(s2)}   "
        f"(deleted {r['deleted_data_files_count']:,} data files no kept snapshot needs; "
        f"time travel to the pre-compaction version is now gone)"
    )

    # Simulated orphan: a copy of one data file under a new name, dated 48 h back, standing in
    # for what a killed write leaves behind (files written, commit never made).
    src = spark.sql(f"SELECT file_path FROM {t}.files LIMIT 1").first()["file_path"].replace("file:", "", 1)
    orphan = os.path.join(os.path.dirname(src), "simulated-orphan-from-killed-write.parquet")
    shutil.copyfile(src, orphan)
    old = time.time() - 48 * 3600
    os.utime(orphan, (old, old))
    s3 = table_state(spark, t)
    out.append(f"  simulated orphan added {fmt_state(s3)}   (1 file on disk that no snapshot points to)")

    cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
    removed = spark.sql(
        f"CALL lake.system.remove_orphan_files(table => '{ident}', older_than => TIMESTAMP '{cutoff}')"
    ).collect()
    s4 = table_state(spark, t)
    log.step("small orphans removed", removed=[r[0] for r in removed], **s4)
    out.append(
        f"  after orphan clean-up  {fmt_state(s4)}   (removed {len(removed)} file(s): "
        f"{', '.join(os.path.basename(r[0]) for r in removed) or 'none'})"
    )
    out.append(f"  orphan gone from disk: {not os.path.exists(orphan)}")
    return out


# ------------------------------------------------------------------ main
def main(spark, args, log):
    started = dt.datetime.now(dt.timezone.utc)
    ui = SparkInput(spark)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {LAB_NS}")
    src_codec = K.table_property(spark, SRC, "write.parquet.compression-codec")
    lines = [
        f"Layout experiment 2: compression, small files, maintenance  {started:%Y-%m-%d %H:%M} UTC  "
        f"app {spark.sparkContext.applicationId}",
        f"source: {SRC}, {RANGE[0][:10]} .. {RANGE[1][:10]} (exclusive), partitioned by day",
        f"real table codec: property {src_codec or 'not set (Iceberg default)'}, "
        f"in its files {actual_codec(spark, SRC)}",
        f"Spark UI for 'MB read': {ui.base}",
        "",
    ]

    tables, info = {}, {}
    for name, (codec, small) in COPIES.items():
        tables[name], info[name] = build_copy(spark, name, codec, small, log)
    rows = {i["rows"] for i in info.values()}
    if len(rows) != 1:
        raise K.PipelineStop(f"copies differ in row count: {rows}")

    lines.append(f"Copies ({rows.pop():,} rows each)")
    lines.append(
        f"  {'copy':12s} {'codec (property / in files)':30s} {'files':>6s} {'MB':>8s} {'avg MB':>8s} {'write s':>8s}"
    )
    for n, i in info.items():
        lines.append(
            f"  {n:12s} {i['codec_property'] + ' / ' + i['codec_in_files']:30s} {i['files']:>6,} "
            f"{i['mb']:>8,.1f} {i['avg_mb']:>8.3f} {i['write_s']:>8.1f}"
        )
    lines.append("")

    q_lines, same = run_queries(spark, tables, ui, log, "A")
    lines += ["Part A: the five copies"] + q_lines + [""]

    lines += maintain_small(spark, tables["ev90_small"], log) + [""]

    q_lines, same_b = run_queries(
        spark, {"ev90_zstd": tables["ev90_zstd"], "ev90_small_compacted": tables["ev90_small"]}, ui, log, "B"
    )
    lines += ["Part B: the small-files copy after compaction, against the one-file-per-day copy"] + q_lines
    lines += [
        "",
        "files / MB planned = data files whose event_ts range overlaps the query (what the table",
        "plans to open). MB read = bytes Spark actually read (stage input, median of rounds 2-4).",
        "Cold = round 1; median of rounds 2-4 reported. Same machine, same container limits.",
        f"All answers identical across copies: {same and same_b}",
    ]

    os.makedirs(OUT_DIR, exist_ok=True)
    path = f"{OUT_DIR}/layout_compression_{started:%Y%m%dT%H%M%SZ}.txt"
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    log.step("written", path=path)


if __name__ == "__main__":
    K.run_job("layout_compression_experiment", main)
