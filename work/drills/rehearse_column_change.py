"""
Rehearsal tool for drill 2, "a column changes in a new export" (self-run; see postmortems/).

The raw exports are evidence, so this never touches what the generator wrote:
  setup     makes /home/jovyan/data/drill as a HARD-LINKED copy of /home/jovyan/data/history
            (no extra disk, every file is the same file), then adds ONE NEW file to the copy only:
            a real November 2025 clickstream file with one column changed, as if a new export
            had arrived with a different shape. No existing file is opened for writing.
  teardown  deletes /home/jovyan/data/drill (only the links and the added file; history is untouched)

    docker compose exec spark python /home/jovyan/work/drills/rehearse_column_change.py setup --kind rename
    docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy drill --month 2025-11
    docker compose exec spark python /home/jovyan/work/drills/rehearse_column_change.py teardown

--kind rename   event_type is called event_name in the new file          (a renamed column)
--kind retype   price_pesewas arrives as a decimal number (float)          (a changed type)
--kind extra    an extra column store_id appears                           (an added column)
"""

import argparse
import glob
import os
import shutil
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

DATA = "/home/jovyan/data"
SRC, DRILL = f"{DATA}/history", f"{DATA}/drill"
DAY = "2025-11-15"
NEW_NAME = "part-zz-rehearsal-new-export.parquet"


def setup(kind):
    if os.path.exists(DRILL):
        sys.exit(f"{DRILL} already exists: run teardown first")
    # hard-linked copy: same files, no extra space; the pipeline only ever reads them
    subprocess.run(["cp", "-al", SRC, DRILL], check=True)
    folder = f"{DRILL}/clickstream/ingest_date={DAY}"
    src_file = sorted(glob.glob(f"{folder}/*.parquet"))[0]
    t = pq.ParquetFile(src_file).read()  # the file alone: no column added from the folder name
    if kind == "rename":
        t = t.rename_columns(["event_name" if c == "event_type" else c for c in t.column_names])
    elif kind == "retype":
        i = t.column_names.index("price_pesewas")
        t = t.set_column(i, "price_pesewas", t.column("price_pesewas").cast(pa.float64()))
    else:
        t = t.append_column("store_id", pa.array(["GH-ACC-01"] * t.num_rows))
    out = f"{folder}/{NEW_NAME}"
    pq.write_table(t, out + ".tmp")
    os.rename(out + ".tmp", out)  # a brand-new directory entry; no linked file was written
    print(
        f"drill copy ready: {DRILL}\nadded {out} ({t.num_rows:,} rows, kind={kind}), copied from {os.path.basename(src_file)}"
    )
    print("columns now:", [(f.name, str(f.type)) for f in t.schema])


def teardown():
    if not os.path.exists(DRILL):
        sys.exit("nothing to remove")
    shutil.rmtree(DRILL)
    print(f"removed {DRILL}; {SRC} untouched")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["setup", "teardown"])
    p.add_argument("--kind", choices=["rename", "retype", "extra"], default="rename")
    a = p.parse_args()
    setup(a.kind) if a.action == "setup" else teardown()
