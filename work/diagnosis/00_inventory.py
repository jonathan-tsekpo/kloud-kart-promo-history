"""
Step 0 of the 05A data diagnosis: inventory of what the generator wrote.

Read-only. Opens only Parquet footers (schemas) and CSV header lines;
it never changes, moves or deletes anything under /home/jovyan/data.

Prints to the screen and writes the same text to
/home/jovyan/work/diagnosis/out/<copy>/00_inventory.txt

Run (PowerShell, from the repository root):
    docker compose exec spark python /home/jovyan/work/diagnosis/00_inventory.py dev
    docker compose exec spark python /home/jovyan/work/diagnosis/00_inventory.py history
"""

import os
import sys
from collections import defaultdict

import pyarrow.parquet as pq

copy = sys.argv[1] if len(sys.argv) > 1 else "dev"
root = f"/home/jovyan/data/{copy}"
out_dir = f"/home/jovyan/work/diagnosis/out/{copy}"
os.makedirs(out_dir, exist_ok=True)
out_path = f"{out_dir}/00_inventory.txt"
_lines = []


def say(text=""):
    print(text, flush=True)
    _lines.append(str(text))


# 1. Top-level folders and files: what exists, how many files, how big.
say(f"== Inventory of {root}")
for entry in sorted(os.listdir(root)):
    path = os.path.join(root, entry)
    n_files, n_bytes, exts = 0, 0, defaultdict(int)
    if os.path.isdir(path):
        for dirpath, _, files in os.walk(path):
            for f in files:
                n_files += 1
                n_bytes += os.path.getsize(os.path.join(dirpath, f))
                exts[os.path.splitext(f)[1] or "(none)"] += 1
    else:
        n_files, n_bytes = 1, os.path.getsize(path)
        exts[os.path.splitext(entry)[1] or "(none)"] += 1
    say(f"{entry:<30} files={n_files:>7,}  MB={n_bytes / 1e6:>9.1f}  types={dict(exts)}")

# 2. Folder layout: show a few example paths per top folder (partition naming).
say("\n== Example paths (first 3 and last 3 per top folder)")
for entry in sorted(os.listdir(root)):
    path = os.path.join(root, entry)
    if not os.path.isdir(path):
        continue
    all_files = sorted(os.path.relpath(os.path.join(d, f), root) for d, _, fs in os.walk(path) for f in fs)
    for p in all_files[:3] + ["..."] + all_files[-3:]:
        say(f"   {p}")

# 3. Schemas: group every Parquet file by its exact schema.
#    More than one schema in a folder = the files do not all agree.
say("\n== Distinct Parquet schemas per top folder")
for entry in sorted(os.listdir(root)):
    path = os.path.join(root, entry)
    files = (
        sorted(
            os.path.join(d, f)
            for d, _, fs in os.walk(path)
            if os.path.isdir(path)
            for f in fs
            if f.endswith(".parquet")
        )
        if os.path.isdir(path)
        else ([path] if path.endswith(".parquet") else [])
    )
    if not files:
        continue
    groups = defaultdict(list)
    for f in files:
        s = pq.read_schema(f)
        key = tuple((fld.name, str(fld.type)) for fld in s)
        groups[key].append(os.path.relpath(f, root))
    say(f"\n-- {entry}: {len(files):,} parquet files, {len(groups)} distinct schema(s)")
    for i, (key, members) in enumerate(groups.items(), 1):
        say(f"  schema {i}: {len(members):,} files, first={members[0]}, last={members[-1]}")
        for name, typ in key:
            say(f"      {name}: {typ}")

# 4. CSV headers (no rows read).
say("\n== CSV headers")
for d, _, fs in os.walk(root):
    for f in fs:
        if f.endswith(".csv"):
            p = os.path.join(d, f)
            with open(p, encoding="utf-8", errors="replace") as fh:
                say(f"  {os.path.relpath(p, root)}: {fh.readline().strip()}")

with open(out_path, "w", encoding="utf-8") as fh:
    fh.write("\n".join(_lines) + "\n")
print(f"\nWritten to {out_path}")
