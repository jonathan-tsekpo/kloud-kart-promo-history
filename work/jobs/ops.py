"""
On-call helper for runbooks/recovery.md. Every command is read-only unless it
says otherwise and you add --yes.

    docker compose exec spark python /home/jovyan/work/jobs/ops.py runs                   # did the last runs finish?
    docker compose exec spark python /home/jovyan/work/jobs/ops.py running                # is a job running right now?
    docker compose exec spark python /home/jovyan/work/jobs/ops.py stop --yes             # stop it
    docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py history --table order_lines
    docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py rollback --table order_lines --snapshot 123   # preview
    docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py rollback --table order_lines --snapshot 123 --yes
    docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py orphans --table events --hours 1             # dry run
    docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py orphans --table events --hours 1 --yes

`runs`, `running` and `stop` need only python; the others start Spark.
"""

import argparse
import datetime as dt
import glob
import json
import os
import sys

RUNS_DIR = "/home/jovyan/work/runs"
TABLES = [
    "events",
    "order_lines",
    "products",
    "promotions",
    "promo_performance",
    "corrections_quarantine",
    "reconciliation",
]


# ------------------------------------------------------------------ no Spark needed
def cmd_runs(a):
    files = sorted(glob.glob(f"{RUNS_DIR}/*.json"))[-a.last :]
    if not files:
        print("No run summaries yet.")
        return
    alive = _spark_submit_processes()
    rows = []
    for f in files:
        d = json.load(open(f))
        note = d.get("error", "")[:90]
        status = d["status"]
        if status == "running" and not alive:
            status, note = "DEAD", "says running but no job is running: it was killed or crashed"
        last = d["steps"][-1]["step"] if d["steps"] else "-"
        if status in ("running", "DEAD", "failed"):
            note = f"{note} (last step: {last})"
        seconds = str(d.get("total_seconds", ""))
        rows.append((d["started_utc"][:19], d["job"], d["copy"], d["scope"], status, seconds, note))
    head = ("started (UTC)", "job", "copy", "scope", "status", "seconds", "note")
    # each column as wide as its longest value, so long job names keep the table aligned
    w = [max(len(r[i]) for r in [head, *rows]) for i in range(6)]

    def line(r):
        return "  ".join([*(r[i].ljust(w[i]) for i in range(5)), r[5].rjust(w[5]), r[6]])

    print(line(head))
    for r in rows:
        print(line(r))


def _spark_submit_processes():
    """(pid, command line) of running pipeline jobs, read from /proc (no extra tools needed)."""
    found = []
    me = os.getpid()
    for d in os.listdir("/proc"):
        if not d.isdigit() or int(d) == me:
            continue
        try:
            argv = open(f"/proc/{d}/cmdline", "rb").read().decode(errors="replace").split("\0")
        except OSError:
            continue
        # a pipeline job = the Spark launcher (spark-submit script or its JVM class) running
        # one of our job files, not ops.py itself
        launcher = (
            os.path.basename(argv[0]) == "spark-submit" or "org.apache.spark.deploy.SparkSubmit" in argv
        )
        job = [
            x
            for x in argv
            if x.startswith("/home/jovyan/work/jobs/") and x.endswith(".py") and not x.endswith("/ops.py")
        ]
        if launcher and job:
            found.append((int(d), " ".join(argv).strip()))
    return found


def cmd_running(a):
    procs = _spark_submit_processes()
    if not procs:
        print("No pipeline job is running.")
    for pid, cmd in procs:
        print(f"RUNNING (pid {pid}):", cmd[-160:])


def cmd_stop(a):
    """Ask running pipeline jobs to stop (SIGTERM). Their unfinished write is not committed."""
    import signal

    procs = _spark_submit_processes()
    if not procs:
        print("No pipeline job is running. Nothing to stop.")
        return
    for pid, cmd in procs:
        if a.yes:
            os.kill(pid, signal.SIGTERM)
            print(f"Sent stop to pid {pid}: {cmd[-120:]}")
        else:
            print(f"WOULD STOP pid {pid}: {cmd[-120:]}  (add --yes)")


# ------------------------------------------------------------------ Spark commands
def _spark():
    from pyspark.sql import SparkSession

    s = SparkSession.builder.appName("kk_ops").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def _table(name):
    if name not in TABLES:
        sys.exit(f"Unknown table {name!r}. Choose one of: {', '.join(TABLES)}")
    return f"lake.kk.{name}", f"kk.{name}"


def cmd_history(a):
    full, _ = _table(a.table)
    spark = _spark()
    rows = spark.sql(f"""
        SELECT s.committed_at, s.snapshot_id, s.parent_id, s.operation,
               s.summary['added-records'] AS added, s.summary['deleted-records'] AS deleted,
               s.summary['total-records'] AS total, h.is_current_ancestor AS in_current_history
        FROM {full}.snapshots s LEFT JOIN {full}.history h ON s.snapshot_id = h.snapshot_id
        ORDER BY s.committed_at""").collect()
    meta = spark.sql(
        f"SELECT made_current_at, snapshot_id FROM {full}.history ORDER BY made_current_at DESC LIMIT 1"
    ).collect()
    print(f"{full}: {len(rows)} snapshots. Current snapshot: {meta[0]['snapshot_id'] if meta else '-'}")
    print(
        f"{'committed_at (UTC)':26} {'snapshot_id':>20} {'operation':10} {'added':>10} {'deleted':>10} {'total':>11} current_history"
    )
    for r in rows[-a.last :]:
        print(
            f"{str(r['committed_at']):26} {r['snapshot_id']:>20} {r['operation']:10} {str(r['added']):>10} "
            f"{str(r['deleted']):>10} {str(r['total']):>11} {r['in_current_history']}"
        )
    spark.stop()


def cmd_rollback(a):
    full, ident = _table(a.table)
    spark = _spark()
    snap = spark.sql(
        f"SELECT snapshot_id, committed_at, operation, summary['total-records'] AS total "
        f"FROM {full}.snapshots WHERE snapshot_id = {int(a.snapshot)}"
    ).collect()
    if not snap:
        spark.stop()
        sys.exit(f"Snapshot {a.snapshot} is not in {full} (expired, or a typo). Nothing changed.")
    s = snap[0]
    now_rows = spark.table(full).count()
    print(
        f"{full}: now {now_rows:,} rows. Target snapshot {s['snapshot_id']} from {s['committed_at']} "
        f"({s['operation']}) had {s['total']} rows."
    )
    if not a.yes:
        print("PREVIEW ONLY. Add --yes to roll back. Nothing changed.")
        spark.stop()
        return
    spark.sql(f"CALL lake.system.rollback_to_snapshot('{ident}', {int(a.snapshot)})").show(truncate=False)
    spark.catalog.refreshTable(full)
    print(
        f"Rolled back. {full} now has {spark.table(full).count():,} rows. Later snapshots are kept in "
        "the history (not deleted) until snapshot expiry."
    )
    spark.stop()


WAREHOUSE = "/home/jovyan/lake/warehouse"  # the "lake" catalog (spark-defaults.conf)


def orphan_data_files(spark, table, hours):
    """Data files in the table's folder that NO snapshot uses, older than `hours`.
    Built from first principles because Iceberg's own procedure refuses anything under 24 h."""
    name = table.split(".")[-1]
    folder = f"{WAREHOUSE}/kk/{name}/data"
    used = {
        r[0].replace("file:", "", 1)
        for r in spark.sql(f"SELECT file_path FROM lake.kk.{name}.all_files").collect()
    }
    cutoff = dt.datetime.now().timestamp() - hours * 3600
    found, young = [], []
    for root, _, files in os.walk(folder):
        for f in files:
            path = os.path.join(root, f)
            if f.startswith(".") and f.endswith(".crc"):  # checksum side-files: follow their file
                base = os.path.join(root, f[1:-4])
                if os.path.exists(base):
                    continue
            if path in used:
                continue
            if os.path.getmtime(path) < cutoff:
                found.append((path, os.path.getsize(path)))
            else:
                young.append((path, os.path.getsize(path), os.path.getmtime(path)))
    return folder, len(used), found, young


def young_warning(young, hours):
    """Unused files too new to delete: almost always left by a job that died minutes ago.
    Say so, and say when they will be old enough, so a '0 files' result is not mistaken
    for 'nothing was left behind'."""
    if not young:
        return None
    newest = max(m for _, _, m in young)
    ready = dt.datetime.fromtimestamp(newest + hours * 3600, dt.timezone.utc)
    age_min = (dt.datetime.now().timestamp() - newest) / 60
    mb = sum(sz for _, sz, _ in young) / 1e6
    return (
        f"WAIT: {len(young)} file(s) used by no snapshot are younger than {hours} h "
        f"({mb:.1f} MB; newest {age_min:.0f} min old), most likely left by a job that died recently. "
        f"They were left alone. Run this again after {ready:%Y-%m-%d %H:%M:%S} UTC to clean them."
    )


def cmd_orphans(a):
    full, _ = _table(a.table)
    if _spark_submit_processes():
        sys.exit("A job is running. Never look for or delete orphan files while a job may be writing.")
    if a.hours < 0.25:
        sys.exit("--hours must be at least 0.25 (15 minutes) so nothing just written is touched.")
    spark = _spark()
    folder, n_used, found, young = orphan_data_files(spark, full, a.hours)
    spark.stop()
    mb = sum(sz for _, sz in found) / 1e6
    print(
        f"{full}: {n_used:,} data files are used by some snapshot. "
        f"{len(found)} file(s) in {folder} are used by none and older than {a.hours} h ({mb:.1f} MB)."
    )
    for path, sz in found[:20]:
        print(f"   {path}  ({sz / 1e6:.1f} MB)")
    if len(found) > 20:
        print(f"   ... and {len(found) - 20} more")
    warning = young_warning(young, a.hours)
    if warning:
        print(warning)
    if not a.yes:
        print("DRY RUN: nothing deleted. Add --yes to delete these files.")
        return
    for path, _ in found:
        os.remove(path)
        crc = os.path.join(os.path.dirname(path), f".{os.path.basename(path)}.crc")
        if os.path.exists(crc):
            os.remove(crc)
    print(f"DELETED {len(found)} orphan data file(s), {mb:.1f} MB.")


def main():
    p = argparse.ArgumentParser(description="On-call helper (see runbooks/recovery.md)")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("runs", help="did the last runs finish?")
    r.add_argument("--last", type=int, default=10)
    sub.add_parser("running", help="is a pipeline job running now?")
    st = sub.add_parser("stop", help="stop running pipeline jobs (preview unless --yes)")
    st.add_argument("--yes", action="store_true")
    h = sub.add_parser("history", help="snapshots of a table")
    h.add_argument("--table", required=True)
    h.add_argument("--last", type=int, default=15)
    rb = sub.add_parser("rollback", help="roll a table back to a snapshot (preview unless --yes)")
    rb.add_argument("--table", required=True)
    rb.add_argument("--snapshot", required=True)
    rb.add_argument("--yes", action="store_true")
    o = sub.add_parser("orphans", help="files no snapshot uses (dry run unless --yes)")
    o.add_argument("--table", required=True)
    o.add_argument("--hours", type=float, default=24.0)
    o.add_argument("--yes", action="store_true")
    a = p.parse_args()
    {
        "runs": cmd_runs,
        "running": cmd_running,
        "stop": cmd_stop,
        "history": cmd_history,
        "rollback": cmd_rollback,
        "orphans": cmd_orphans,
    }[a.cmd](a)


if __name__ == "__main__":
    main()
