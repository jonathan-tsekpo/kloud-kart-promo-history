# Runtime report

> **DRAFT (2026-12-16 15:15 UTC).** Filled only from recorded runs (`work/runs/*.json`, `work/baseline/runs*.csv`, `work/measure/stages_*.txt`). Rows marked **TO MEASURE** are still to be run. Nothing in here is estimated unless it says *Inference*.

## Target

From the brief (Brief fact, Evalu8 05A):

- A full rebuild of the curated history in **under 20 minutes** on the lab machine.
- One month reprocessed in **under 3 minutes**, without touching the other months.
- Both "measured, not estimated".
- A straight answer on whether Kloud Kart needs distributed processing **at today's volume and at triple it**, and what the cheaper alternative would have been.

The course adds: stop tuning only when under target *with margin for growth*, because a job that scrapes under the line today has not really met it at triple (Source fact: Learning Path, tuning loop, "When to stop").

## Method

- **Hardware / container spec**
  - Host: Windows laptop, Docker Desktop (WSL 2). Shared with the operating system and other apps.
  - Spark container: **4 CPU / 6 GB, no swap** (course limits, not raised). Spark 4.1.2, Java 21.0.11, Iceberg runtime 1.11.0 (My record, container logs). Local mode, `spark-defaults.conf` as given (4 GB driver memory, event logging on).
  - "Laptop" container for the single-machine runs: **2 CPU / 2 GB** (course limits). Python with pandas (Adwoa's script, unchanged) and DuckDB 2.0.1 (memory limit 1,500 MB, 2 threads, spill to `/tmp`).
- **What was timed, from which event to which event**
  - Spark jobs: the job's own run summary (`work/runs/<start>_<job>_<copy>_<scope>.json`). From the script's start to its last step. Each step is timed separately.
  - Pandas and DuckDB: `work/baseline/run_measured.py`. Wall clock of the child process, from launch to exit. Also records process peak memory (`getrusage`), container peak (cgroup `memory.peak`) and kernel OOM kills.
  - Where time goes inside Spark: `work/jobs/stage_report.py`, which reads the history server and prints the slowest stages with task counts, shuffle sizes, spill and task p50 / p95 / max.
- **Runs, warm or cold, and which figure is reported**
  - "Cold" = first run after `docker compose restart spark`. "Warm" = later runs.
  - Tuning rows: 2 warm runs per variant, median reported.
  - Target rows: **TO MEASURE.** 1 cold + 3 warm runs on a quiet machine. Median, worst and (where runs allow) p95 reported.
  - "Quiet machine": history server stopped (`docker compose --profile history stop spark-history`), heavy apps closed. The history server is started only afterwards, to read the stage report.
- **How to reproduce**
  ```powershell
  # same-job comparison (raw exports -> 74-row promotion table)
  docker compose exec spark spark-submit /home/jovyan/work/jobs/spark_promo_from_raw.py --copy history [--conf KEY=VALUE]
  docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/baseline/run_measured.py --job duckdb history
  docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/baseline/run_measured.py --job analyst history
  docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_promo.py --copy history
  # where Spark spends its time
  docker compose --profile history start spark-history
  docker compose exec spark python /home/jovyan/work/jobs/stage_report.py kk_spark_promo_from_raw_history_all
  # targets
  docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history
  docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2025-11
  ```
  > Check before submitting: these commands must match the README exactly (profile and service names).

## Results

p95 is shown as "n/a" where there are too few runs for it to mean anything.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild, history (1×), Spark, untuned, **month layout** (before the mid-lab change) | 1: 906.2 s | (1 run) | n/a | 906.2 s (15.1 min) | Historical; layout since changed |
| Full rebuild, 1×, **day layout**, listing setting, old events code (two shuffles) | 1 cold: 1,591.0 s | (1 run) | n/a | 1,591.0 s (26.5 min) | **No**. Led to H4 |
| **Full rebuild, 1×, day layout, H4 events code (one shuffle)**, quiet machine | cold 742.6 s; warm 730.9, 736.7, 1,407.2 s | **736.7 s (12.3 min, warm)** | n/a | 1,407.2 s (23.5 min) | **Median yes, with margin. Worst run no**: in the 1,407 s run every step, including untouched ones, took about 2× as long → host contention (see Caveats) |
| Full rebuild, **2×** (separate tables), day layout, old events code | 1: 2,663.0 s | (1 run) | n/a | 2,663.0 s (44.4 min) | **No** |
| Full rebuild, **2×**, day layout, H4 code | 1: 2,740.9 s | (1 run) | n/a | 2,740.9 s (45.7 min) | **No.** Events write 1,874 → 1,547 s, but event reconcile 408 → 657 s |
| One month (2025-11) rerun, history, **month layout** (before the mid-lab change) | 1 cold: 127.6 s | (1 run) | n/a | 127.6 s | Historical; layout since changed |
| One month (2025-11) rerun, day layout, H4 code, whole `run_all --month` command, **before H5** | cold 347.2 s; warm 334.9, 344.0, 353.0 s | 344.0 s (5.7 min, warm) | n/a | 353.0 s | **No.** Led to H5 |
| **One month (2025-11) rerun, after H5 (month-only work)**, whole `run_all --month` command | cold 101.4 s; warm 108.0, 106.1, 106.8 s | **106.8 s (1.8 min, warm)** | n/a | 108.0 s | **Yes, with margin.** Same promotion numbers as the single-machine job (0 of 14 metrics differ) |
| One month (**2026-03**, the month with all 1,884 corrections), after H5 | 1: 174.6 s | (1 run) | n/a | 174.6 s | Yes, **narrowly** (2.9 min). Corrections re-applied (merge 17.4 s) |
| One month (2026-07 / 08 / 09) rerun, during the mid-lab change | 173.4, 195.6, 141.3 s | 173.4 s | n/a | 195.6 s | **2 of 3 over 3 min.** These runs also did the schema change, reference load, full promotion table and reconcile. What the target times = open decision |
| Promotion table from raw, Pandas (Adwoa's script), 2 GB laptop | see table below | | | | Fails above 2.5% of today's volume |
| Promotion table from raw, DuckDB, 2 GB laptop, 1× | cold 56.7; warm 44.0, 38.7 s | 41.4 s (warm) | n/a | 56.7 s | Same 74 rows as Spark (within 0.01). Process peak 1,555–1,557 MiB |
| Promotion table from raw, Spark untuned, 1× | 286.1, 511.2 s (quiet) | 398.7 s | n/a | 511.2 s | Same 74 rows as DuckDB |
| Promotion table from raw, Spark with listing setting, 1× | 262.7, 225.3 s | 244.0 s | n/a | 262.7 s | |
| Promotion table from raw, DuckDB, 2 GB laptop, 2× | 38.1, 49.7, 55.0 s | 49.7 s | n/a | 55.0 s | Same 74 rows as Spark at 2× (within 0.01). Process peak 1,648–1,708 MiB |
| Promotion table from raw, Spark with listing setting, 2× | 452.3, 510.4, 510.0 s | 510.0 s | n/a | 510.4 s | |
| Same, at 3× | **not measurable**: generator maximum is 2.0 | | | | Inference from 1× → 2×, see Caveats |

**Adwoa's script on the 2 GB laptop** (My record, `work/baseline/runs.csv`):

| Copy (share of today's volume) | Clickstream events | Result | Seconds | Process peak MiB | Container peak MiB |
|---|---|---|---|---|---|
| dev (2%) | 2,165,073 | finished | 81.9 | 1,533 | 1,483 |
| s025 (2.5%) | 2,701,380 | finished | 72.2 | 1,822 | 1,762 |
| s03 (3%) | 3,223,678 | killed, out of memory | 75.9 | 2,108 | 2,048 |
| s05 (5%) | 5,375,020 | killed, out of memory | 81.1 | 2,106 | 2,048 |
| s10 (10%) | 10,768,351 | killed, out of memory | 68.7 | 2,105 | 2,048 |
| history (100%) | 107,923,388 | killed, out of memory | 68.1 | 2,103 | 2,048 |

Largest scale it survives: **2.5%**. It dies while still reading the clickstream.

## Before / after

Job: `spark_promo_from_raw.py`, history copy, 4 CPU / 6 GB. One change per row, with the hypothesis written down before the run (My record unless marked).

| Query / stage | Before | After | Change |
|---|---|---|---|
| **H1** "Dedup shuffle is slow because it carries every event column" → select 5 columns before dedup. Shuffle written | 1,081.4 MB | 1,093.0 MB | **Refuted.** No change: Spark's optimizer already drops unused columns. Whole-job times (546.7 / 490.1 → 715.3 / 370.3 s) were taken with the history server running and are not comparable |
| **H2** "File listing is slow: one task per tiny file" → `spark.sql.sources.parallelPartitionDiscovery.parallelism=16`. File-listing stage | 9,199 tasks, 73.4 s | stage gone | **Confirmed** |
| H2: "events planned" step | 51.7, 100.6 s | 9.2, 7.6 s | about −44 to −93 s |
| H2: tasks in the whole job | 12,090 | 2,907 | −9,183 (about one per clickstream file) |
| H2: whole job (quiet) | 286.1, 511.2 s (median 398.7) | 262.7, 225.3 s (median 244.0) | Direction right, but within run-to-run variation (see Caveats) |
| **H3** "200 near-empty shuffle tasks cost time" → `spark.sql.shuffle.partitions=16` (on top of H2). Heavy shuffle-read stage | 19 tasks, 56.4 s | 16 tasks, 92.8 s; task p50 11.2 s | **Refuted, worse.** The near-empty tasks cost almost nothing (p50 0.00 s). Spark's adaptive execution was already merging the heavy shuffle into 19 pieces; forcing 16 made each piece bigger |
| H3: whole job | 262.7, 225.3 s | 310.9, 363.6 s | slower |
| **H4** "The by-day events write is slow because every event is shuffled twice (by event_id to dedup, then by day for the table)" → shuffle once by day, dedup within each day, table write without a second shuffle (`write.distribution-mode=none`). Full rebuild, 1×, cold | 1,591.0 s | 742.6 s | **Confirmed.** −848 s (−53%) |
| H4: events write step | 1,091.0 s | 430.8 s | −660 s |
| H4: shuffle written, whole rebuild | 18,729 MB | 10,489 MB | −8,240 MB (the second full shuffle of events is gone) |
| H4: spill, whole rebuild (memory / disk) | 33,705 / 6,726 MB | 16,056 / 2,393 MB | dedup stage spill 18,153 / 4,456 MB → 0 |
| H4: table-write stage | 24 tasks, p50 55.1 s, 365.3 s | 159 tasks, p50 7.2 s, 300.6 s | more, smaller tasks |
| **H5** "The month rerun is overhead-bound (91 MB read, 166 stages): it redoes whole-history work" → month run skips unchanged reference files, skips the corrections merge when none are in scope, caches the correction check, recomputes only promotions touching the month. `run_all --month 2025-11`, warm median | 344.0 s | 106.8 s | **Confirmed.** −237 s (−69%) |
| H5: reference reload | 12.1 s | 0.1 s | skipped (source files unchanged) |
| H5: corrections check + merge (none in November) | 82.0 s | 20.8 s | merge skipped; check no longer re-reads order lines per count |
| H5: promotion table | 101.5 s | 17.3 s | 5 of 74 promotions recomputed |
| H5: reconcile (orders + events + corrections) | 48.1 s | 12.6 s | |
| **Layout** (events, 107,493,310 rows): daily files vs monthly files ordered by time (8 MB row groups). Files / average size | 730 / 1.85 MB (day) | 46 / 31.77 MB (month-sorted) | 16× fewer, 17× bigger files |
| Layout: Adwoa's last 90 days by day + category, median of 3 warm (cold) | 1.98 s (4.00), 90 files / 204.0 MB | 1.92 s (2.07), 7 files / 223.4 MB | equal within noise; same answer |
| Layout: one day by category | 0.18 s (0.38), 1 file / 2.1 MB | 0.25 s (0.43), 1 file / 58.8 MB | day reads 28× less data |
| Layout: whole table, purchases per month | 4.01 s (6.43), 730 files | 2.59 s (3.79), 46 files | month-sorted about 35% faster |

Layout rows: `work/jobs/layout_experiment.py`, output `work/measure/layout_experiment_20261216T223820Z.txt`; the monthly copy lives in a separate namespace (`lake.kk_lab`), so the real tables are untouched. Decision and rule in ADR-002.

**Kept:** the listing setting and H4. **Dropped:** forcing shuffle partitions (Spark's adaptive execution decides). **Not tuned by settings:** the remaining heavy, uneven shuffle stage (task p50 0.40 s vs max 39.86 s). It comes from file layout: about 30 large old monthly files next to about 9,200 tiny daily ones. It belongs to the layout experiments and the skew decision.

## Caveats

- **Run-to-run variation on this machine is large.** Two untuned quiet runs took 286.1 s and 511.2 s. The reference step does the same tiny work every time, yet took 9.2 to 21.5 s. So the variation comes from the host, not the job (Inference: Windows/WSL sharing CPU and disk, operating-system file cache, power mode). Whole-job differences smaller than about 200 s are not evidence on their own. Stage-level evidence (tasks, shuffle sizes, a stage disappearing) is stable and carries the conclusions.
- **The history server running alongside roughly doubles job time here.** One control run with it running took 750.3 s (every step about 2.5× slower). That run is excluded; the 715.3 s run in H1 is treated the same way.
- **"Cold" is only partly cold.** Restarting the container does not clear the WSL host's file cache.
- **The 2 GB laptop's container memory counter includes file cache.** DuckDB at 1× showed 2,048 MiB in the container counter but was not killed; its process peak was about 1,556 MiB. The process peak is the figure used.
- **`cpus=8` in Adwoa's script output** is the host's CPU count. Docker limits CPU time, not the number of CPUs a process sees.
- **Tuning rows are medians of 2 runs.** That is enough to show direction, not to give a p95.
- **Triple volume is inferred, not measured.** The generator refuses `--scale` above 2.0 (My record: its error message). The 3× answer comes from the 1× → 2× trend and assumes growth stays roughly proportional. TO WRITE once the 2× runs exist.
- **Version difference.** The image runs Spark 4.1.2 and Java 21; the course text says 4.1.3 and 17. All numbers are from the image as given.
- **Wall times of Spark stages overlap.** A stage can look slow on the history server while it is only waiting on another stage.
