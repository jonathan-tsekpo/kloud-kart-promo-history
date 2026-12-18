"""
Table maintenance for the two big curated tables, with before/after evidence:

1. Compaction    (rewrite_data_files)  - many small files -> fewer target-size files
   + manifest rewrite (rewrite_manifests) - every rerun adds small metadata files that
     each later read and write must open; this merges them (added 2026-12-17, when
     month reruns had slowed from 107 s to about 230 s with nothing else changed)
2. Snapshot expiry (expire_snapshots)  - keep the last RETAIN_LAST snapshots and
                                          anything newer than EXPIRE_DAYS
3. Orphan clean-up (remove_orphan_files) - files no snapshot points to, e.g. left
                                          by a killed write; only files older than
                                          --orphan-hours (default 24) are deleted

Run it only when no other job is writing (the "lake" catalog is a file-system
catalog: not safe for concurrent writers).

    docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --copy dev

Iceberg's orphan procedure refuses ages under 24 hours (a safety rule). To clean up
straight after a failed run, use ops.py orphans instead (runbooks/recovery.md, section 7).
"""

import datetime as dt
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402

TABLES = [K.T_EVENTS, K.T_ORDER_LINES]
# Defaults (--retain-last 10, --expire-days 7) keep enough history for time travel.
# Snapshots tagged by apply_corrections.py (before/after each correction run) are never
# expired while their tag lives (2 years): see improvement.md.


def stats(spark, t):
    f = spark.sql(
        f"SELECT count(*) AS files, coalesce(sum(file_size_in_bytes), 0) AS bytes, "
        f"coalesce(avg(file_size_in_bytes), 0) AS avg_bytes FROM {t}.files"
    ).first()
    s = spark.sql(f"SELECT count(*) AS n FROM {t}.snapshots").first()
    tags = spark.sql(f"SELECT count(*) AS n FROM {t}.refs WHERE type = 'TAG'").first()
    m = spark.sql(f"SELECT count(*) AS n FROM {t}.manifests").first()
    return {
        "data_files": f["files"],
        "mb": round(f["bytes"] / 1e6, 1),
        "avg_file_mb": round(f["avg_bytes"] / 1e6, 2),
        "snapshots": s["n"],
        "tags": tags["n"],
        "manifests": m["n"],
    }


def main(spark, args, log):
    if args.orphan_hours < 24:
        raise K.PipelineStop(
            "--orphan-hours must be at least 24 here (Iceberg safety rule). "
            "For a same-day clean-up after a failed run use ops.py orphans."
        )
    now = dt.datetime.now(dt.timezone.utc)
    expire_before = (now - dt.timedelta(days=args.expire_days)).strftime("%Y-%m-%d %H:%M:%S")
    orphan_before = (now - dt.timedelta(hours=args.orphan_hours)).strftime("%Y-%m-%d %H:%M:%S")
    for t in TABLES:
        ident = t.split(".", 1)[1]  # "kk.events" (procedures take the name without catalog)
        log.step(f"{ident} before", **stats(spark, t))

        r = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{ident}')").first()
        log.step(
            f"{ident} compacted",
            rewritten_files=r["rewritten_data_files_count"],
            added_files=r["added_data_files_count"],
        )

        r = spark.sql(f"CALL lake.system.rewrite_manifests(table => '{ident}')").first()
        log.step(
            f"{ident} manifests rewritten",
            rewritten=r["rewritten_manifests_count"],
            added=r["added_manifests_count"],
        )

        r = spark.sql(
            f"CALL lake.system.expire_snapshots(table => '{ident}', "
            f"older_than => TIMESTAMP '{expire_before}', retain_last => {args.retain_last})"
        ).first()
        log.step(
            f"{ident} snapshots expired",
            deleted_data_files=r["deleted_data_files_count"],
            deleted_manifest_files=r["deleted_manifest_files_count"],
        )

        orphans = spark.sql(
            f"CALL lake.system.remove_orphan_files(table => '{ident}', "
            f"older_than => TIMESTAMP '{orphan_before}')"
        ).collect()
        log.step(f"{ident} orphans removed", files=len(orphans))

        log.step(f"{ident} after", **stats(spark, t))


if __name__ == "__main__":
    K.run_job("maintain_tables", main)
