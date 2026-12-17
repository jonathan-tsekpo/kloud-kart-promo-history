# Kloud Kart batch pipeline (lab 05A)

PySpark batch jobs that rebuild the curated Iceberg tables from the generator's
output. Every cleaning rule comes from `data_findings.md` (F-xx numbers in the code).

## Run

From the repository root, with the containers up (`docker compose up -d`).
Try everything on `dev` first, then run on `history` for the real numbers.

```powershell
# whole pipeline, one Spark session
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history

# on the 2% dev sample the 5 unusable corrections are 14% of 35, so the 1% stop fires;
# for dev test runs only, raise the limit:
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy dev --max-unusable-pct 20

# one month only (same result for that month as a full rebuild)
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy dev --month 2025-11

# table maintenance (compaction, snapshot expiry, orphan clean-up); not while another job runs
docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --copy dev
```

Each job can also be run on its own with the same arguments, in this order:
`create_tables.py`, `load_reference.py`, `load_order_lines.py`, `apply_corrections.py`,
`load_events.py`, `build_promo_performance.py`, `reconcile.py` (add `--deep` for a
key-by-key check).

A month rerun of order lines must be followed by `apply_corrections.py` for the
same month, because reloading the month resets its discounts. `run_all.py` does both.

## Mid-lab change (2026-12-16): last 90 days by day and category; why each line was corrected

`evolve_tables.py` (also run automatically by `run_all.py`, safe to repeat) changes the
existing tables without rewriting history: adds `category` to `events` and `order_lines`,
adds `correction_reason` and `correction_raised_on` to `order_lines`, and switches both
tables from month to day partitions for new writes. Then rewrite only the last 90 days
with the normal one-month command:

```powershell
docker compose exec spark spark-submit /home/jovyan/work/jobs/evolve_tables.py --copy history
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2026-07
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2026-08
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2026-09
```

Rows in months that were not rewritten keep `category` null (their files are untouched);
`build_promo_performance.py` always takes category from `products`. Any later full
rebuild fills `category` everywhere and writes every month by day.

## Did it finish?

Every run writes `work/runs/<start time>_<job>_<copy>_<scope>.json`:
`"status": "running"` while it runs, then `"ok"` or `"failed"` with the error.
A job that stops on bad input exits with code 2 and prints `PIPELINE STOPPED`.
Nothing is written by the step that stopped.

## Scale test: separate tables

To run the whole pipeline on a bigger generator copy without touching the real
tables, set `KK_NAMESPACE` (default `kk`). The 2× test writes to `lake.kk_x2`:

```bash
docker compose exec -e KK_NAMESPACE=kk_x2 spark spark-submit /home/jovyan/work/jobs/run_all.py --copy x2
```

The run summary records the namespace. Every job also lists the clickstream
files in 16 tasks (`spark.sql.sources.parallelPartitionDiscovery.parallelism=16`,
tuning row H2 in `runtime_report.md`).

## Tables (catalog `lake`, namespace `kk`)

| Table | Contents | Partitioned by |
|---|---|---|
| `products` | Product catalogue | none |
| `promotions` | Promotion calendar, times in UTC (= Ghana), `is_month_end` flag | none |
| `order_lines` | One row per order line, latest export, corrections applied (with reason and date raised), `is_sale` = delivered, `category` | day of `order_ts` (older files: month) |
| `events` | One row per event, both platforms unified, `category` | day of `event_ts` (older files: month) |
| `corrections_quarantine` | Corrections that could not be applied, with the reason (latest run) | none |
| `promo_performance` | One row per promotion: window vs the 4 nearest earlier ordinary days | none |
| `reconciliation` | Row counts per stage, with the reason for every difference (appended per run) | none |

`dev` and `history` load into the same tables: they hold whichever copy was loaded last.
The run summary and the `reconciliation` table record which copy it was.

## Stops on purpose

The pipeline refuses to continue (exit code 2, nothing written) when:
- a raw file's columns or types differ from the known layouts (old or new platform);
- a CSV header changes, or promotion rows do not parse;
- an event type is not one of view / add_to_cart / purchase / search / wishlist;
- a product ID appears twice in the catalogue;
- more than 1% of Finance's corrections cannot be applied;
- the reconciliation does not add up.

## Files

| File | Job |
|---|---|
| `kk_common.py` | Shared: arguments, schemas, layout checks, readers, cleaning rules, run summary |
| `create_tables.py` | Creates the tables if missing (safe to rerun) |
| `evolve_tables.py` | Mid-lab change: new columns + month-to-day partitioning, no history rewrite (safe to rerun) |
| `load_reference.py` | Products and promotions |
| `load_order_lines.py` | Order exports to `order_lines` |
| `apply_corrections.py` | Finance's list to `order_lines` via MERGE INTO; quarantine; 1% stop |
| `load_events.py` | Clickstream to `events` |
| `build_promo_performance.py` | `promo_performance` |
| `reconcile.py` | `reconciliation` + markdown table for `data_findings.md` |
| `maintain_tables.py` | Compaction, snapshot expiry, orphan clean-up, with before/after counts |
| `run_all.py` | Runs the load steps in order in one session |
| `month_rerun_check.py` | Evidence: a month rerun gives the same rows as the full rebuild, row by row (time travel), and leaves other months untouched |
| `layout_compression_experiment.py` | Evidence: compression codecs and small files on a 90-day copy in `lake.kk_lab`, then compaction, snapshot expiry and orphan clean-up with their effect |
| `check_tables.py` | Evidence (read-only): files per partition layout, mid-lab columns filled, corrections before/after from the table's history |
| `audit_corrections.py` | Improvement: before/after report of a correction run from its bookmarks (tags), read-only |
| `compare_promo.py` | Evidence: the promotion table against the single-machine result, metric by metric |
| `spark_promo_from_raw.py` | Measurement: the promotion job straight from the raw exports, for the engine comparison and tuning runs (`--conf`) |
| `stage_report.py` | Measurement: stage-by-stage evidence from the Spark history server |
| `layout_experiment.py` | Evidence: day files against month files sorted by time, on Adwoa's queries |
| `ops.py` | On-call helper for `runbooks/recovery.md` (run status, history, rollback, orphans) |
