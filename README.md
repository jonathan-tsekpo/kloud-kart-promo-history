# Kloud Kart promotion history (lab 05A)

Two years of Kloud Kart's clickstream and order exports, diagnosed, cleaned into Iceberg tables,
and turned into a per-promotion performance table, plus the measurements and decisions behind it.

**Read first:** [`data_findings.md`](data_findings.md) (what is wrong with the exports),
[`client_memo.md`](client_memo.md) (the one-page answer for Nana),
[`runtime_report.md`](runtime_report.md) (measurements), [`decisions/`](decisions) (ADR-001 to ADR-004),
[`improvement.md`](improvement.md), [`runbooks/recovery.md`](runbooks/recovery.md), [`postmortems/`](postmortems).

**Labels used in the documents:** *Brief fact* (stated in the lab brief), *Source fact* (from a named
outside source), *My record* (measured or seen in my own runs on this machine; the evidence is under
`work/`), *Inference* (reasoned from those, with the steps shown), *Assumption* (taken as true without
checking), *Open question* (not known yet, with how to find out).

## 0. Rebuild everything from a fresh clone

Prerequisites, environment and generator are as provided (sections 1–6 below). In order:

```bash
cp .env.example .env                       # set COHORT (and a JUPYTER_TOKEN of your own)
docker compose up -d
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'

# the whole pipeline: tables, mid-lab changes, reference, order lines, corrections, events,
# promotion table, reconciliation (stops with "PIPELINE STOPPED" if anything does not add up)
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history

# one month on its own (by order/event time; corrections for that month re-applied)
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2025-11

# checks and audit
docker compose exec spark spark-submit /home/jovyan/work/jobs/check_tables.py --copy history
docker compose exec spark spark-submit /home/jovyan/work/jobs/audit_corrections.py --copy history
docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --copy history

# the single-machine alternative on the 2 GB laptop, and the cross-check against the table
docker compose --profile baseline run --rm --entrypoint pip pandas install --target /home/jovyan/work/.pylib duckdb==2.0.1
docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/baseline/run_measured.py --job duckdb history
docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_promo.py --copy history

# optional evidence runs (results in work/measure/; test copies go to lake.kk_lab, real tables untouched)
docker compose exec spark spark-submit /home/jovyan/work/jobs/month_rerun_check.py mark --month 2026-03
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2026-03
docker compose exec spark spark-submit /home/jovyan/work/jobs/month_rerun_check.py compare --month 2026-03
docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_experiment.py --copy history
docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_compression_experiment.py --copy history
```

Expected (cohort as given): 5,310,290 raw order lines → 5,089,479 curated; 107,923,388 raw events →
107,493,310 curated; 1,884 corrections applied, 5 quarantined; 74 promotions; `compare_promo` reports
0 differing metrics. Every run writes a summary to `work/runs/`.

| Folder | What is in it |
|---|---|
| `work/diagnosis/` | read-only diagnosis scripts 00–05 and their outputs (`out/history/`) |
| `work/jobs/` | the pipeline and its tools (see `work/jobs/README.md`) |
| `work/baseline/` | Pandas and single-machine (DuckDB) runs with peak memory |
| `work/runs/`, `work/measure/`, `work/audit/` | run summaries; stage reports, layout experiments and month-rerun checks; correction audits |
| `runbooks/recovery.md` | on-call runbook: did it finish, recover, rerun a month, roll back, audit |
| `postmortems/` | one blameless post-mortem per drill or incident |
| `work/drills/` | raw evidence behind each post-mortem |

No secrets are committed: `.env` is git-ignored and only `.env.example` (empty values) is in the repo.

### Assumptions

The judgement calls the results rest on, where each is used, and what changes if it is wrong.

| Assumption | Used in | If it is wrong |
|---|---|---|
| Ghana time is UTC all year (no daylight saving), so times with no zone are read as UTC | all time handling | every promotion's hours shift |
| The same hours on the 4 nearest earlier ordinary days are a fair "normal" for a promotion | promotion lift (`build_promo_performance.py`) | lift is over- or understated, e.g. around paydays or holidays |
| Lines of 20 or more units are the one bulk buyer and do not count toward promotion results | F-01; lift | if bulk sales count as promotion success, lifts are understated (business decision still open) |
| The app clock is exactly 1 hour late for every app order from March 2025 to April 2026 (measured median 60.7 min, all over 30 min) | F-02 clock fix | a few orders land in the wrong hour |
| Copies of a duplicated event are identical, so they fall on the same day (true for all 429,495 measured) | duplicate removal within each day (tuning H4) | a copy on another day would be counted twice |
| Growth to triple follows a straight line from 1× to 2× | ADR-001; the 3× figures | the laptop could run out of memory before 3× |
| The 2 GB container stands in for Adwoa's laptop | Pandas baseline; ADR-001 | her laptop could fail sooner or later than measured |
| "Sales" means delivered lines, net of discount; there is no cost data | all results; the memo | the results say nothing about profit |

### Tested on

- Windows 11 Business, Docker Engine 29.9.3 (Docker Desktop on WSL2).
- Image `quay.io/jupyter/pyspark-notebook:2026-07-13`: Python 3.13.14, Spark 4.1.2, Java 21.0.11,
  pyarrow 24.0.0, pandas 2.2.3; Iceberg Spark runtime 1.11.0; DuckDB 2.0.1 in the 2 GB laptop container.
- Container limits as pinned in `docker-compose.yml`: Spark 4 CPUs / 6 GB, laptop 2 CPUs / 2 GB.
- **Fresh-clone rebuild** (section 0 in a new folder with new data volumes), 18 Dec 2026, at commit
  `d4b39a51a8e05d384818391a41de1dd11acf474c`: every expected count above matched, the month rerun and its
  reconciliation passed, and `compare_promo` reported 0 differing metrics.
- Later commits change the runbook text, add the lint settings and reformat the code (imports sorted, one
  unused import removed; no change to what the code does). Checked with a run on the 2% dev sample into
  separate test tables, 18 Dec 2026: the same counts as before the change
  (`work/runs/20261218T103907Z_run_all_dev_all.json`).
- On 19 Dec 2026, `ops.py orphans` gained a warning for unused files that are still too new to delete
  (post-mortem `postmortems/2026-12-19-killed-month-run.md`); what it finds and deletes is unchanged. Checked
  on a test folder and in the container.

### Python, requirements and code checks

- **Python 3.13** (`.python-version`), the version in the provided image. Inside Docker nothing needs
  installing except DuckDB (section 0).
- **`requirements.txt`** pins the image's PySpark, pyarrow and pandas (so the code can be checked outside
  Docker against the same versions), DuckDB, and the lint tool `ruff`.
- **Lint and format:** rules are listed explicitly in `ruff.toml`, so a newer ruff cannot change the
  result by turning on more rules.

  ```bash
  python -m venv .venv && . .venv/bin/activate      # Windows: .venv\Scripts\activate
  pip install ruff==0.16.9
  ruff check .
  ruff format --check .
  ```
- **Not checked, on purpose:** `generate_history.py` and `analyst_promo_report.py`. Both were supplied
  with the lab and are kept exactly as provided: the generator defines the raw exports (the evidence),
  and Adwoa's script is the baseline that is measured "exactly as she runs it". Reformatting either would
  make it differ from what was supplied.

---

# Environment as provided

Everything runs on your own machine in Docker. You need Docker Desktop (or
Docker Engine with Compose v2), about 8 GB of free RAM and about 12 GB of free
disk (the image is about 7 GB; the full history is a few GB).

| File | What it is |
|---|---|
| `docker-compose.yml` | JupyterLab with PySpark 4.1 (local mode), the Iceberg runtime, the Spark UI, an optional history server, and the 2 GB "laptop" for the Pandas baseline |
| `spark-defaults.conf` | Mounted into the container: loads Iceberg and defines the catalog `lake` |
| `generate_history.py` | Rebuilds the two-year export for your cohort |
| `analyst_promo_report.py` | Adwoa's Pandas script, exactly as she runs it |
| `.env.example` | Variables to copy into `.env` |

## 1. Start the environment

```bash
cp .env.example .env            # set COHORT and a JUPYTER_TOKEN of your own
docker compose up -d            # first start downloads the image and the Iceberg jar
docker compose ps               # iceberg-jar should show "exited (0)", spark "running"
```

Open `http://localhost:8888/lab?token=<your JUPYTER_TOKEN>`. While a Spark
session is running, its UI is at `http://localhost:4040` (a second session at
the same time gets 4041). If a port is taken on your machine, change it in `.env`.

The Spark container is pinned to 4 CPUs and 6 GB of memory with no swap. Don't
change the limits: your measurements have to be comparable with everyone else's.

## 2. Generate the history

Run the generator inside the container, so it writes straight into the data
volume:

```bash
# a small copy for development (a few minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'

# the full two-year history (allow 20-40 minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

`$COHORT` is read inside the container from your `.env`: set it to the cohort
name you were given, exactly. The same cohort and scale always produce the
same data. The output folder must not already contain anything.

## 3. Where things live

| Path in the container | Stored in | What goes there |
|---|---|---|
| `/home/jovyan/work` | `./work` on your disk | your code, notebooks, ADRs and reports |
| `/home/jovyan/data` | Docker volume `kk-data` | the generated exports (treat as read-only) |
| `/home/jovyan/lake/warehouse` | Docker volume `kk-lake` | the Iceberg catalog `lake` |
| `/home/jovyan/lake/spark-events` | Docker volume `kk-lake` | Spark event logs |

The data and warehouse live in volumes, not in `./work`, because bind-mounted
folders are slow for thousands of files on Windows and macOS, and that
slowness would end up in your measurements. Browse them in JupyterLab's
terminal or with `docker compose exec spark bash`.

## 4. Run a batch job

For anything you time, submit a script rather than running notebook cells:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/<your_job>.py
```

`spark-defaults.conf` sets up Iceberg, the `lake` catalog, 4 GB of driver
memory and event logging. It deliberately leaves every performance setting at
Spark's default. Set those in your own code.

To see the UI of a job that has already finished:

```bash
docker compose --profile history up -d spark-history
# then http://localhost:18080
```

## 5. Run the Pandas baseline

```bash
docker compose --profile baseline run --rm pandas
echo $?     # 137 means the kernel killed it for running out of memory
```

It runs Adwoa's script against `/home/jovyan/data/history` with 2 GB of memory
and 2 CPUs, and writes `work/baseline_report.csv` if it gets that far. To point
it at another generated copy, for example the dev one:

```bash
BASELINE_DATASET=dev docker compose --profile baseline run --rm pandas
```

Watch its memory from another terminal with `docker stats`.

## 6. Reset

```bash
docker compose down        # stop; keeps the data, the warehouse and the jar
docker compose down -v     # also deletes the generated data and the warehouse
```
