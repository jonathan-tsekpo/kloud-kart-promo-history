# Runtime report

## Target

From the brief (Brief fact, Evalu8 05A):

- A full rebuild of the curated history in **under 20 minutes** on the lab machine.
- One month reprocessed in **under 3 minutes**, without touching the other months.
- Both "measured, not estimated".
- A straight answer on whether Kloud Kart needs distributed processing **at today's volume and at triple it**, and what the cheaper alternative would have been.

The course adds: stop tuning only when under target *with margin for growth*, because a job that scrapes under the line today has not really met it at triple (Source fact: Learning Path, tuning loop, "When to stop").

## Method

Filled only from recorded runs (`work/runs/*.json`, `work/baseline/runs*.csv`, `work/measure/*.txt`, `work/audit/*.md`), 16–17 December 2026. Nothing in here is estimated unless it says *Inference*.

- Hardware / container spec
  - Host: Windows laptop, Docker Desktop (WSL 2). Shared with the operating system and other apps.
  - Spark container: **4 CPU / 6 GB, no swap** (course limits, not raised). Spark 4.1.2, Java 21.0.11, Iceberg runtime 1.11.0 (My record, container logs). Local mode, `spark-defaults.conf` as given (4 GB driver memory, event logging on).
  - "Laptop" container for the single-machine runs: **2 CPU / 2 GB** (course limits). Python with pandas (Adwoa's script, unchanged) and DuckDB 2.0.1 (memory limit 1,500 MB, 2 threads, spill to `/tmp`).
- What was timed, from which event to which event
  - Spark jobs: the job's own run summary (`work/runs/<start>_<job>_<copy>_<scope>.json`). From the script's start to its last step. Each step is timed separately.
  - Pandas and DuckDB: `work/baseline/run_measured.py`. Wall clock of the child process, from launch to exit. Also records process peak memory (`getrusage`), container peak (cgroup `memory.peak`) and kernel OOM kills.
  - Where time goes inside Spark: `work/jobs/stage_report.py`, which reads the history server and prints the slowest stages with task counts, shuffle sizes, spill and task p50 / p95 / max.
- Runs, warm or cold, and which figure is reported
  - "Cold" = first run after `docker compose restart spark`. "Warm" = later runs.
  - Tuning rows: 2 warm runs per variant, median reported.
  - Target rows: 1 cold + 3 warm runs on a quiet machine. The median of the warm runs and the worst run are reported. p95 is not reported: with 3–4 runs it would just be the worst run.
  - "Quiet machine": history server stopped (`docker compose --profile history stop spark-history`), heavy apps closed. The history server is started only afterwards, to read the stage report.
- How to reproduce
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
  # month rerun = full rebuild, row by row (mark, rerun, compare)
  docker compose exec spark spark-submit /home/jovyan/work/jobs/month_rerun_check.py mark --month 2025-11
  docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2025-11
  docker compose exec spark spark-submit /home/jovyan/work/jobs/month_rerun_check.py compare --month 2025-11
  # adaptive execution off (alternate with runs without --conf)
  docker compose exec spark spark-submit /home/jovyan/work/jobs/spark_promo_from_raw.py --copy history --conf spark.sql.adaptive.enabled=false
  # layout experiments, audit report, maintenance
  docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_experiment.py --copy history
  docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_compression_experiment.py --copy history
  docker compose exec spark spark-submit /home/jovyan/work/jobs/audit_corrections.py --copy history
  docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --copy history
  ```

## Results

**Headline:**
- **Full rebuild: met.** 12.3 min, median of 3 warm runs on 16 Dec; 16.5 min (1 run) on 17 Dec after the data fixes.
- **One month: met.** November 1.8 min (16 Dec) and 2.2 min (17 Dec, 3 runs, after the reconciliation fix). March, which re-applies all 1,884 corrections, 2.9 min (16 Dec) and 2.4 min (17 Dec from 10:43, 3 runs). One exception: on the morning of 17 Dec March took 4.5 min (median of 3), when every run on the machine was slower.
- **A month rerun gives the same rows as the full rebuild, row by row, and leaves every other month untouched** (checked by time travel for March and November; table below).
- **At 2× the full rebuild misses on this machine** (45.7 min).
- A single 2 GB machine produced the same promotion results in under a minute at 1× and at 2×.

p95 is shown as "n/a" where there are too few runs for it to mean anything.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild, history (1×), Spark, untuned, **month layout** (before the mid-lab change) | 1: 906.2 s | (1 run) | n/a | 906.2 s (15.1 min) | Historical; layout since changed |
| Full rebuild, 1×, **day layout**, listing setting, old events code (two shuffles) | 1 cold: 1,591.0 s | (1 run) | n/a | 1,591.0 s (26.5 min) | **No**. Led to H4 |
| **Full rebuild, 1×, day layout, H4 events code (one shuffle)**, quiet machine | cold 742.6 s; warm 730.9, 736.7, 1,407.2 s | **736.7 s (12.3 min, warm)** | n/a | 1,407.2 s (23.5 min) | **Median yes, with margin. Worst run no**: in the 1,407 s run every step, including untouched ones, took about 2× as long → host contention (see Caveats) |
| Full rebuild, 1×, after the app-clock and bulk-buyer fixes (data_findings F-02, F-01), 17 Dec | 1: 992.9 s | (1 run) | n/a | 992.9 s (16.5 min) | Yes. Slower than 16 Dec (736.7 s), like every run on 17 Dec (see Caveats). Same 74 promotions as the single-machine job, 0 of 14 metrics differing |
| Full rebuild, **2×** (separate tables), day layout, old events code | 1: 2,663.0 s | (1 run) | n/a | 2,663.0 s (44.4 min) | **No** |
| Full rebuild, **2×**, day layout, H4 code | 1: 2,740.9 s | (1 run) | n/a | 2,740.9 s (45.7 min) | **No.** Events write 1,874 → 1,547 s, but event reconcile 408 → 657 s |
| One month (2025-11) rerun, history, **month layout** (before the mid-lab change) | 1 cold: 127.6 s | (1 run) | n/a | 127.6 s | Historical; layout since changed |
| One month (2025-11) rerun, day layout, H4 code, whole `run_all --month` command, **before H5** | cold 347.2 s; warm 334.9, 344.0, 353.0 s | 344.0 s (5.7 min, warm) | n/a | 353.0 s | **No.** Led to H5 |
| **One month (2025-11) rerun, after H5 (month-only work)**, whole `run_all --month` command | cold 101.4 s; warm 108.0, 106.1, 106.8 s | **106.8 s (1.8 min, warm)** | n/a | 108.0 s | **Yes, with margin.** Same promotion numbers as the single-machine job (0 of 14 metrics differ) |
| One month (**2026-03**, the month with all 1,884 corrections), after H5 | 174.6 s (16 Dec 23:38); 17 Dec: 276.2 (first of the morning, also created the audit bookmarks), 272.2, 266.4 s | 272.2 s (17 Dec, 3 runs) | n/a | 276.2 s | **No** on 17 Dec (4.5 min); yes on 16 Dec (2.9 min). See Caveats |
| One month (2026-03), 17 Dec 09:35, **stopped by the reconciliation** | 1: stopped after 118.5 s, at the last step | n/a | n/a | n/a | Every data step finished and matched the full rebuild row by row (table below); the reconciliation counted app orders by the uncorrected time and stopped the run. Fixed (see Caveats) |
| **One month (2026-03), 17 Dec after the reconciliation fix**, quiet machine, no restart | 143.5, 143.4, 142.3 s | **143.4 s (2.4 min)** | n/a | 143.5 s | **Yes, with 37 s margin.** 1,884 corrections re-applied each run; reconciliation passed |
| **One month (2025-11), 17 Dec after the reconciliation fix**, quiet machine, no restart | 130.1, 128.5, 134.0 s | **130.1 s (2.2 min)** | n/a | 134.0 s | **Yes, with 46 s margin.** Reconciliation passed |
| One month (2026-07 / 08 / 09) rerun, during the mid-lab change | 173.4, 195.6, 141.3 s | 173.4 s | n/a | 195.6 s | **2 of 3 over 3 min.** These runs also did the schema change, reference load, full promotion table and reconcile. What the target times = open decision |
| Promotion table from raw, Pandas (Adwoa's script), 2 GB laptop | see table below | | | | Fails above 2.5% of today's volume |
| Promotion table from raw, DuckDB, 2 GB laptop, 1× | cold 56.7; warm 44.0, 38.7 s | 41.4 s (warm) | n/a | 56.7 s | Same 74 rows as Spark (within 0.01). Process peak 1,555–1,557 MiB |
| Promotion table from raw, Spark untuned, 1× | 286.1, 511.2 s (quiet) | 398.7 s | n/a | 511.2 s | Same 74 rows as DuckDB |
| Promotion table from raw, Spark with listing setting, 1× | 262.7, 225.3 s | 244.0 s | n/a | 262.7 s | |
| Promotion table from raw, DuckDB, 2 GB laptop, 2× | 38.1, 49.7, 55.0 s | 49.7 s | n/a | 55.0 s | Same 74 rows as Spark at 2× (within 0.01). Process peak 1,648–1,708 MiB |
| Promotion table from raw, Spark with listing setting, 2× | 452.3, 510.4, 510.0 s | 510.0 s | n/a | 510.4 s | |
| Same, at 3× | **not measurable**: generator maximum is 2.0 | | | | Inference from 1× → 2×, see Caveats |

**Month rerun = full rebuild, row by row** (My record, `work/jobs/month_rerun_check.py`, `work/measure/month_rerun_check_*.txt`). "Before" is the version written by the full rebuild of 17 Dec 08:10 (no run of that month in between); "after" is the version the month rerun wrote. The month's rows are compared row by row in both directions (duplicates included); every other month by row count and a checksum over every column.

| Month | Table | Month's rows before / after | Only before / only after | Other months before / after | Checksum equal |
|---|---|---|---|---|---|
| 2026-03 | events | 4,951,418 / 4,951,418 | 0 / 0 | 102,541,892 / 102,541,892 | yes |
| 2026-03 | order_lines (incl. 1,884 corrections) | 233,853 / 233,853 | 0 / 0 | 4,855,626 / 4,855,626 | yes |
| 2026-03 | promo_performance (all 74) | 74 / 74 | 0 / 0 | – | – |
| 2025-11 | events | 4,670,547 / 4,670,547 | 0 / 0 | 102,822,763 / 102,822,763 | yes |
| 2025-11 | order_lines (exported twice) | 220,811 / 220,811 | 0 / 0 | 4,868,668 / 4,868,668 | yes |
| 2025-11 | promo_performance (all 74) | 74 / 74 | 0 / 0 | – | – |

Each table got a new version (the month was really rewritten), with identical content.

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
| **H6 Adaptive execution** on (Spark's default) vs off (`--conf spark.sql.adaptive.enabled=false`), whole promotion job, runs alternated on / off / on / off, 17 Dec, quiet machine | on: 295.4, 270.5 s (median 283.0) | off: 283.7, 285.2 s (median 284.5) | **No measurable effect.** Kept on (the default); no setting added |
| H6: stages / tasks, whole job (`work/measure/stages_local-1797501224119.txt` on, `…500928775.txt` off) | on: 66 stages, 3,450 tasks | off: 50 stages, 6,244 tasks | Off runs every shuffle in 200 tasks, most near-empty (p50 0.00–0.03 s) |
| H6: the heavy shuffles (1,093 MB and 165.7 MB read) | on: merged into 19 and 5 tasks, task p50 5.4 s and 44.3 s | off: 200 tasks each, task p50 0.43 s and 0.92 s | Why the totals tie (Inference from these rows): adaptive execution saves the overhead of thousands of tiny tasks, but merges the 165.7 MB shuffle into 5 heavy tasks on 4 cores, so one core does two in a row. Spill 0 either way |
| **Compression** (`layout_compression_experiment.py`, last 90 days of events, 16,034,761 rows, one file per day, 90 files). Size | zstd (what the real tables use, checked in their files): **204.0 MB** | snappy 314.8 MB; gzip 231.6 MB; uncompressed 507.6 MB | zstd 35% smaller than snappy, 60% smaller than uncompressed |
| Compression: writing the copy (1 write each, zstd first) | zstd 61.5 s | snappy 37.8 s; gzip 41.1 s; uncompressed 34.3 s | zstd slowest, but it was written first (see Caveats) |
| Compression: Adwoa's 90 days by day + category, median of 3 warm (cold) | zstd 1.71 s (3.60) | snappy 2.10 (1.93); gzip 2.17 (2.46); uncompressed 1.66 (1.92) | **No measurable difference**; same answer on every copy |
| Compression: every column, every row (count + checksum) | zstd 4.82 s (7.21) | snappy 4.67 (6.04); gzip 5.21 (6.27); uncompressed 4.80 (5.61) | No measurable difference |
| **Small files** (same 90 days, zstd, rows spread over 40 tasks). Files / size / average | 1 file per day: 90 / 204.0 MB / 2.27 MB | 3,600 / 322.1 MB / 0.09 MB | 40× the files, 58% more bytes to scan |
| Small files: Adwoa's 90 days, median of 3 warm (cold) | 1.71 s (3.60) | **8.28 s (12.08)** | **4.8× slower** |
| Small files: every column, every row | 4.82 s (7.21) | 8.99 s (9.55) | 1.9× slower |
| Small files: one day (1 file vs 40 files) | 0.12 s | 0.13 s | no measurable difference at this size |
| **Compaction** of the small-files copy (`rewrite_data_files`, 32.3 s). Files in the table | 3,600 (322.1 MB) | 90 (250.8 MB) | back to one file per day |
| Compaction: Adwoa's 90 days / every column, against the one-file-per-day copy | 1 file per day: 1.58 s / 5.74 s | compacted: 1.69 s / 5.24 s | same speed as never having had small files |
| Compaction: disk (all files under the table, incl. one checksum file per data file) | 7,200 files, 324.7 MB | 7,380 files, 577.4 MB | **Disk use rises**: old files are kept for time travel until their versions expire |
| **Snapshot expiry** (keep the last 1) | 7,380 files, 577.4 MB, 3 versions | 180 files, 252.8 MB, 1 version | 3,600 data files deleted, 324.6 MB freed; time travel to before compaction gone |
| **Orphan clean-up** on one simulated orphan (a copy of a data file, dated 48 h back, standing in for a killed write's leftover) | 181 files, 255.3 MB | 180 files, 252.8 MB | the orphan, and only it, removed |
| **Maintenance** (`maintain_tables.py`, normal settings: keep 10 versions or 7 days), real tables, 17 Dec | events 730 files, order lines 729 files (details below the table) | unchanged: 0 compacted, 0 expired, 0 orphans | Nothing to do yet (see below) |
| Maintenance, aggressive (`--expire-days 0 --retain-last 1`), **2× test tables only** | order lines 6 versions, 2 tags; events 3 versions | order lines 2 versions (newest + bookmarked), 762 files deleted; events 1 version, 761 files deleted; tags 2 → 2 | Clean-up works and the audit bookmarks survive it (improvement.md) |
| **Layout** (events, 107,493,310 rows): daily files vs monthly files ordered by time (8 MB row groups). Files / average size | 730 / 1.85 MB (day) | 46 / 31.77 MB (month-sorted) | 16× fewer, 17× bigger files |
| Layout: Adwoa's last 90 days by day + category, median of 3 warm (cold) | 1.98 s (4.00), 90 files / 204.0 MB | 1.92 s (2.07), 7 files / 223.4 MB | equal within noise; same answer |
| Layout: one day by category | 0.18 s (0.38), 1 file / 2.1 MB | 0.25 s (0.43), 1 file / 58.8 MB | day reads 28× less data |
| Layout: whole table, purchases per month | 4.01 s (6.43), 730 files | 2.59 s (3.79), 46 files | month-sorted about 35% faster |

Maintenance on the real tables, 17 Dec: events held 730 files (1,413.4 MB, 33 versions) and order lines 729 files (96.1 MB, 56 versions, 2 tags). Nothing changed because every version was under 7 days old and daily files cannot be merged across days. Order-line files average 0.13 MB.

Layout rows: `work/jobs/layout_experiment.py`, output `work/measure/layout_experiment_20261216T223820Z.txt`; the monthly copy lives in a separate namespace (`lake.kk_lab`), so the real tables are untouched. Decision and rule in ADR-002.

Layout experiment 2 rows: `work/jobs/layout_compression_experiment.py`, output `work/measure/layout_compression_20261217T100453Z.txt`, copies in `lake.kk_lab`. "Bytes scanned" = the size of the files a query opens (from the table's file list), as in experiment 1; for queries that read only some columns the bytes actually read are lower.

**Kept:** the listing setting, H4, H5, and adaptive execution at its default (on). **Dropped:** forcing shuffle partitions (Spark's adaptive execution decides). **Not tuned by settings:** the remaining heavy, uneven shuffle stage (task p50 0.40 s vs max 39.86 s). It comes from file layout: about 30 large old monthly files next to about 9,200 tiny daily ones. It belongs to the layout experiments and the skew decision.

## Caveats

- **Run-to-run variation on this machine is large.** Two untuned quiet runs took 286.1 s and 511.2 s. The reference step does the same tiny work every time, yet took 9.2 to 21.5 s. So the variation comes from the host, not the job (Inference: Windows/WSL sharing CPU and disk, operating-system file cache, power mode). Whole-job differences smaller than about 200 s are not evidence on their own. Stage-level evidence (tasks, shuffle sizes, a stage disappearing) is stable and carries the conclusions.
- **The history server running alongside roughly doubles job time here.** One control run with it running took 750.3 s (every step about 2.5× slower). That run is excluded; the 715.3 s run in H1 is treated the same way.
- **"Cold" is only partly cold.** Restarting the container does not clear the WSL host's file cache.
- **The 2 GB laptop's container memory counter includes file cache.** DuckDB at 1× showed 2,048 MiB in the container counter but was not killed; its process peak was about 1,556 MiB. The process peak is the figure used.
- **`cpus=8` in Adwoa's script output** is the host's CPU count. Docker limits CPU time, not the number of CPUs a process sees.
- **Tuning rows are medians of 2 runs.** That is enough to show direction, not to give a p95.
- **Triple volume is inferred, not measured.** The generator refuses `--scale` above 2.0 (My record: its error message). The 3× figures come from a straight line through 1× and 2×, which assumes growth stays proportional:
  - single-machine promotion job: about 55–60 s, peak about 1,850 MiB of 2,048;
  - Spark promotion job: about 750 s.
  The Spark full rebuild was measured at 2× (2,740.9 s) and is already over target there.
- **Version difference.** The image runs Spark 4.1.2 and Java 21; the course text says 4.1.3 and 17. All numbers are from the image as given.
- **Wall times of Spark stages overlap.** A stage can look slow on the history server while it is only waiting on another stage.
- **Promotion results changed on 17 Dec.** The app-clock and bulk-buyer fixes (data_findings F-02, F-01) changed the promotion numbers. Timing rows before that rebuild measured the earlier version of the job.
- **The same month rerun differed by day.** March took 174.6 s on 16 Dec at 23:38, and 266–276 s in three runs on 17 Dec. Steps the code change does not touch also took about 2× as long (order lines written 19.3 → 43–48 s; events 37.4 → 52–54 s), so this is the machine or the tables' growing history, not the code (Inference; see the November check below). Both days are reported; neither is dropped. Checks that ruled causes out (My record): a full Windows/WSL and Docker restart with the charger in and best-performance power (November still 234.2 and 228.7 s), and merging the tables' metadata files (manifests 4 → 1 and 5 → 1; November still 265.3 and 228.3 s). The cause was not found.
- **A month-run bug found by the row-by-row check (17 Dec).** After the app-clock fix (F-02), the loader filed app orders by the corrected time but the reconciliation still counted them by the recorded time, so app orders in the first hour of a month were expected in the previous month. The March rerun stopped at its last step (expected 233,863, curated 233,853). The data was right (identical to the full rebuild, row by row); the check was wrong. Fix: one shared definition of the corrected time, used by both (`app_clock_fixed` in `kk_common.py`). The November runs after the fix passed. Month-run timings before 17 Dec 08:10 predate the clock fix and were not affected.
- **The 17 Dec slowdown went away by itself.** November took 228–265 s on the morning of 17 Dec and 128.5–134.0 s from 10:25, with no change to the steps that had slowed. Cause still unknown.
- **Compression write times are single writes,** and the zstd copy was written first, so it may include start-up cost. They are not enough to choose a codec on write speed.
- **Spark's "input" figure does not count reads of these tables.** It showed 0.7 MB for a scan of a 204 MB copy, so it is not used. Bytes scanned come from the table's own file list.
- **Code changed between some rows.** The promotion-job comparison (single machine vs Spark, 1× and 2×) was measured before tuning H5 added a filter to only the days promotions use. Those rows describe the job as it was then. The H5 rows were measured afterwards.
- **Spark's peak memory was not recorded by a tool.** One `docker stats` glance during the first full rebuild showed about 5.6 of 6 GB and CPU about 386%. That is an observation, not a measurement. The single-machine peaks come from the process itself.
- **Maintenance had nothing to do on the real tables.** No version was older than 7 days, and daily files cannot be merged across days. Its effect is shown on test copies instead: version expiry on the 2× tables (improvement.md), and compaction, expiry and orphan clean-up on the 90-day small-files copy (Before / after). The orphan there was simulated, not left by a real killed write.
- **The 2× test copy** was produced by the same generator at its maximum scale, with the same cohort, and written to separate tables (`lake.kk_x2`) so the real tables were never touched.
