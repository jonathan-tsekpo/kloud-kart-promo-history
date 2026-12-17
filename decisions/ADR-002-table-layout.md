# ADR-002: File events and order lines by day in zstd-compressed files, one file per day, accepting small files, and write each day once

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Jonathan Tsekpo

## Context

The curated tables hold two years of history: 107,493,310 events and 5,089,479 order lines (My record). The first build filed both tables **by month** of their own timestamp. That gave few, large files (events: 26 data files) and a full rebuild of 906 s, untuned (My record).

Part-way through, Adwoa said most of her questions now look at **the last 90 days, by day and by category** (Brief fact). Filing by month means a question about one day still has to open that whole month's files. Any change also had to land on the tables already there, without rebuilding two years of history (Brief fact).

The brief asks the layout decision to cover partitioning, file size and compression (Brief fact). Compression and file size were measured in a second experiment on a copy of the last 90 days of events (16,034,761 rows), so the real tables were untouched (My record, `work/measure/layout_compression_20261217T100453Z.txt`).

Two targets constrain the layout: a full rebuild in under 20 minutes, and one month reprocessed in under 3 minutes without touching the others (Brief fact).

Filing by day matches how Adwoa asks. The open question was whether a cheaper layout would serve her just as well: monthly files with rows sorted by time can also skip data, because every file records its earliest and latest timestamp. The choice therefore rests on a measurement, not on which layout sounds faster. The decision rule was set before the numbers were seen:
- days at least about 20% faster on Adwoa's question in every warm run → keep days;
- within about 20% → keep days for reasons other than speed;
- monthly-sorted clearly faster → switch back with the same partition change.

The day layout was decided on 2026-12-16; compression and file size were added to this record on 2026-12-17.

What the measurements showed (My record; details under Alternatives A and E and in Consequences):
- Adwoa's 90-day question took **1.98 s on daily files and 1.92 s on monthly files sorted by time** (median of 3 warm runs; 90 files / 204 MB against 7 files / 223 MB opened; same answer). That is equal within noise, so speed on her main question did not decide it. Days were kept because her narrower by-day questions read far less data (one day: 2.1 MB against 58.8 MB), the write needs no time sort, and the small-file cost is known and reversible.
- One reason in the rule set beforehand, that days make a month rerun smaller, turned out to be wrong: monthly files also replace exactly one month on a rerun. It was removed after the measurement and is not part of this decision.
- Compression: on the 90-day copy zstd files were 204.0 MB, against 314.8 MB for snappy, 231.6 MB for gzip and 507.6 MB uncompressed, with no measurable difference in query time. zstd is the tables' current setting (checked in their files).
- File size: the same 90 days split into 3,600 small files (40 per day) made Adwoa's question 4.8× slower (8.28 s against 1.71 s); compaction brought it back to one file per day and the same speed (1.69 s against 1.58 s). The maintenance job compacts any day that collects many files.

## Decision

We file events and order lines by **day** of their own timestamp, with a `category` column, in **zstd**-compressed files of **one file per day**, introduced by partition evolution so the existing history was not rewritten. We write each day's rows once: we shuffle events once by day, remove duplicates within each day, and write without a second shuffle (`write.distribution-mode = none`).

## Alternatives considered

### Alternative A: Keep monthly files, with rows sorted by time inside each file

- **How it would work:** Partition by month, as in the first build, but write each month's rows in timestamp order. Each file and each row group inside it records its earliest and latest time, so a by-day question skips the parts that cannot match.
- **Why it is attractive:** Far fewer files (26 instead of 730 for events). The monthly full rebuild was 906 s even untuned (My record). No change to the tables' partitioning.
- **Why rejected:** A by-day question still opens every month in its range and relies on statistics inside files, not on the folder structure. How much it skips depends on how well the rows are sorted, and sorting adds a cost to every write. Measured (My record, `work/measure/layout_experiment_20261216T223820Z.txt`, best version of the rival: ordered by time, 8 MB row groups, 46 files):

  | Question | Daily: files / MB / median s | Monthly sorted: files / MB / median s |
  |---|---|---|
  | Adwoa: last 90 days by day and category | 90 / 204.0 / **1.98** | 7 / 223.4 / **1.92** |
  | One day by category | 1 / 2.1 / **0.18** | 1 / 58.8 / **0.25** |
  | Whole table, purchases per month | 730 / 1,347.9 / **4.01** | 46 / 1,461.3 / **2.59** |

  On Adwoa's question the two are equal within noise, and monthly-sorted is better for whole-table reads (about 35% faster, 16× fewer files). It is rejected narrowly, for three reasons:
  - a single-day question reads 28× more data from monthly files, and that gap grows with volume because monthly files rely on skipping blocks inside bigger files;
  - every write needs a time sort: the sorted copy took 500.7 s against 430.8 s for the daily write in the full rebuild (different jobs, so indicative only: Inference);
  - switching now means a partition change back, a new write path and re-measuring every target, for about 1.5 s on a whole-table read nobody has asked for. The switch stays cheap later if whole-table reads start to dominate.

### Alternative B: Partition by day and by category

- **How it would work:** Two partition fields: `days(ts)` and `category`.
- **Why it is attractive:** A question about one category on one day opens only that category's file.
- **Why rejected:** Many more, much smaller files (one per day per category instead of one per day), on a table that already has small daily files. Every write and every month rerun gets slower. Category is a small filter after the day is chosen.

### Alternative C: A separate daily summary table for Adwoa

- **How it would work:** Leave the curated tables monthly and build a small table of counts per day and category from them.
- **Why it is attractive:** Very fast for exactly her questions, and no change to the big tables.
- **Why rejected:** The brief asks for the change to land on the tables already there. It also adds one more table to keep in step with every rerun and correction, and any question it was not built for still hits monthly files.

### Alternative D: Day partitions, written the default way (two shuffles)

- **How it would work:** As decided, but leave Iceberg's default write, which shuffles every row by day before writing. Duplicates are removed beforehand with a separate shuffle by event id.
- **Why it is attractive:** Default settings, no special coupling between the cleaning code and the table property.
- **Why rejected:** Measured: full rebuild **1,591 s (26.5 min), over target**. Every event was moved twice, 18.7 GB shuffled in total, with 22.6 GB spilled in the de-duplication stage (My record, cold run). The single-shuffle write took the same rebuild to **742.6 s (12.4 min)**, with the same rows and reconciliation passed (My record, cold run).

### Alternative E: Compress with snappy instead of zstd

- **How it would work:** Same layout, with the table property `write.parquet.compression-codec = snappy`.
- **Why it is attractive:** A common default for Parquet, often described as faster to write and read. In our single writes of the 90-day copy, snappy took 37.8 s against 61.5 s for zstd (My record).
- **Why rejected:** Measured on the same 90 days (My record): snappy files are 54% bigger (314.8 MB against 204.0 MB), and queries were no faster (Adwoa's question 2.10 s against 1.71 s; every column 4.67 s against 4.82 s, within noise). The write-time difference comes from one write per codec, with zstd written first, so it may include start-up cost; it is not strong enough to trade 54% more storage for. Switching would also mean rewriting both tables. gzip (231.6 MB) and no compression (507.6 MB) were larger than zstd and no faster.

## Consequences

- **What this buys:**
  - A question about a day or a range of days opens only those days' files.
  - A single-day question opens one small file (2.1 MB) instead of part of a month's file (58.8 MB).
  - Every new row carries its category.
  - The smallest files of the codecs measured (zstd: 35% smaller than snappy, 60% smaller than uncompressed), with no measured query cost.
  - The change landed without rewriting history: the schema and partition change took 2.6 s (My record); older months kept their monthly files until rewritten.
  - The full rebuild at today's volume is under target with margin: 742.6 s cold, 736.7 s median of 3 warm runs (My record, 16 Dec); 992.9 s after the 17 Dec data fixes, on a day when every run was slower (runtime_report.md).
- **What this costs:**
  - Many small files: 730 event files averaging 1.85 MB, against 46 averaging 31.8 MB for monthly-sorted. A read of the whole table was about 35% slower on daily files (4.01 s against 2.59 s median) (My record). Compaction cannot merge across days.
  - zstd may write more slowly than snappy (61.5 s against 37.8 s for 90 days, single writes, zstd first: not proven).
  - Small files have a measured price: 40 files per day made Adwoa's question 4.8× slower and the data 58% bigger. Daily files are one per day today, but anything that writes a day in many small pieces (frequent small loads, as in the live feed of 5B) needs compaction, and compaction leaves the old files on disk until their versions expire (322 → 577 MB, then 253 MB after expiry, My record).
  - It buys little query speed at this volume: Adwoa's 90-day question takes about 2 s either way. A single day reads 2.1 MB instead of 58.8 MB (0.18 s against 0.25 s).
  - The fast write depends on two things staying together: the cleaning code handing over rows grouped by day, and the table property. If someone changes one without the other, the write either fails loudly (rows not grouped) or falls back to the slow double shuffle. Both cases are visible, not silent.
  - De-duplication now happens within a day. That is correct only because duplicate copies are identical and share a timestamp (data_findings F-05). A duplicate that arrived with a different day would survive, but reconcile counts one row per event id independently and stops the run.
- **What it costs the client if I am wrong:**
  - Measured: Adwoa's main question is no faster than with sorted monthly files at today's volume. If her narrower by-day questions turn out to be rare, Kloud Kart carries 16× more files and about 35% slower whole-table reads for little gain. Month reruns were also slower on daily files (344.0 s median, against 127.6 s on the earlier monthly layout; other changes happened in between, so this is not a clean comparison). The way back is cheap: the same partition change used for months → days, with no history rewrite.
  - If the rebuild grows faster than the data, the 20-minute target fails again as volume grows. Measured: at 2× the rebuild took 2,740.9 s even with the single-shuffle write (My record).
- **What would make me revisit this:**
  - Sorted monthly files become clearly faster on Adwoa's question as volume grows (re-run `layout_experiment.py` on a larger copy).
  - Most questions turn out to read the whole table, where daily files were about 35% slower.
  - Rebuild time at 2× is over target.
  - Questions move to finer grain (by hour) or coarser grain (by quarter).
  - File counts grow enough that planning time dominates small queries, or days start to collect many small files (compaction then becomes routine, not optional).
  - Write time becomes the limit for the rebuild target: then re-measure the codecs' write speed properly (several writes, alternated) before switching.

## What this survives

- **A killed write:** each write is one atomic commit, so readers see the old day files or the new ones, never half. Orphaned files are cleaned with `ops.py orphans` (runbook §7).
- **A month rerun:** replaces exactly that month's days. Row for row the same as the full rebuild, with every other month untouched (My record: 2026-03 and 2025-11, `month_rerun_check.py`).
- **A changed column in the exports (drill):** the layout check stops the run before anything is written.
- **Requirements moving again:** partition evolution was already used once (months → days) without rewriting history, and could be used again.
- **Growth to 2× and 3×:** not within target on this machine. The 2× rebuild took 2,740.9 s with the single-shuffle write (My record), and 3× is beyond the generator. The layout itself still works: one file per day.
