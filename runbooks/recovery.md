# Recovery runbook — Kloud Kart history pipeline

> For whoever is on call. You do not need to have read the code.
> Every command runs in PowerShell from the repository root, with the
> containers up (`docker compose up -d`). Written 2026-12-16, before the drills;
> updated after each drill (see "Changes to this runbook").

## 0. What you are looking after

- **What it does:** reads the raw exports (never changes them) and rebuilds the tables Adwoa
  queries: `lake.kk.order_lines`, `lake.kk.events`, `lake.kk.promo_performance` and four small ones.
- **How it runs:** `run_all.py` runs these steps in order, in one go:
  create tables → evolve tables → reference → **order lines** → **corrections** → **events** →
  promotion performance → reconciliation.
- **Two facts that make recovery simple:**
  1. **Each table write is all-or-nothing.** A write that is killed half-way leaves the table exactly
     as it was before that write. Readers never see half a table.
  2. **Every step can be re-run safely.** A load replaces its own scope (everything, or one month);
     corrections *replace* a discount, never add to it. Running the same command twice gives the same result.
- **One weakness to know** (section 8): between steps, tables can be out of step with each other
  for a short time (e.g. order lines reloaded but corrections not yet re-applied).

## 1. Start, stop, check

| I want to… | Command |
|---|---|
| Start the containers | `docker compose up -d` |
| Rebuild everything (about 15 min) | `docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history` |
| Rebuild one month (about 2–3 min) | `docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2025-11` |
| Is a job running right now? | `docker compose exec spark python /home/jovyan/work/jobs/ops.py running` |
| Did the last runs finish? | `docker compose exec spark python /home/jovyan/work/jobs/ops.py runs` |
| Stop a running job | Ctrl + C in its window. If the window is gone: `docker compose exec spark python /home/jovyan/work/jobs/ops.py stop --yes` |
| Watch memory / CPU | `docker stats $(docker compose ps -q spark)` (second window; Ctrl + C to leave; works whatever the folder is called) |
| See what Spark is doing | http://localhost:4040 while a job runs; finished jobs: `docker compose --profile history up -d spark-history`, then http://localhost:18080 |

**Healthy:** in the Spark UI the stage progress bars move; `docker stats` shows CPU well above 100%.
A full rebuild spends about 7 of its 12–17 minutes writing events. That is normal.
**Stuck:** no stage progress and CPU near 0% for 10 minutes, or memory pinned at the 6 GB limit.
Stop the job and go to section 3.

## 2. Did the run finish?

Run `docker compose exec spark python /home/jovyan/work/jobs/ops.py runs`. Read the `status` column:

| Status | Meaning | Do |
|---|---|---|
| `ok` | Every step finished and the reconciliation added up | Nothing |
| `failed` + `STOPPED: …` | The pipeline refused bad input **on purpose** (exit code 2). The step that stopped wrote nothing | Section 4 |
| `failed` + another error | It crashed (a bug, or memory) | Section 3 |
| `DEAD` | The summary says running but no job is running: it was killed | Section 3 |
| `running` | A job is still going | Wait; check it is healthy (section 1) |

Also check the exit code straight after a run, in the same window: `$LASTEXITCODE`
(0 = ok, 2 = stopped on purpose, 137 = killed for memory, anything else = crash).

The run summaries are JSON files in `work/runs/` (one per run; the `steps` list shows how far it got).

## 3. Recover from a failed or killed run

1. **Make sure nothing is running:** `ops.py running` must say "No pipeline job is running".
   Never run two jobs at once: the table catalogue is not safe for two writers.
2. **Find where it stopped:** `ops.py runs` shows the last step reached. You may also have been told
   already: since 20 Dec 2026 the next job of the same scope prints `WARNING: earlier ... run(s) ...
   never finished` when it starts, and records them in its run summary (`unfinished_earlier_runs`).
3. **Look at the table that step was writing** (for a killed load_events: `events`):
   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py history --table events
   ```
   - If the newest snapshot is **older than the run's start time**: the killed write never committed.
     The table is still the previous good version and readers saw nothing half-written.
   - If there is a snapshot **from this run**: that write completed before the kill.
4. **Run the same command again.** It is safe to repeat (section 0). For a killed full rebuild, run
   the full rebuild; for a killed month rerun, run that month again.
5. **Check:** `ops.py runs` shows `ok`, and the reconciliation in that run passed (it stops the run if
   counts do not add up).
6. **Clean up what the killed write left behind:** data files it wrote but never committed
   ("orphan files"). They are invisible to readers but take disk space. Section 7 (same day is fine).
7. **If it was killed for memory (137):** do not raise the container limits (the brief forbids it).
   Re-run once; if it fails again at the same step, record it and escalate. It is a pipeline problem.

## 4. The pipeline stopped on purpose (`PIPELINE STOPPED`)

These stops mean **the input changed**. Do not edit the code to make the message go away until you
know why the input changed. The step that stopped wrote nothing. Earlier steps of the same run may already
have written, but only from files that passed their own checks, so every table still holds good data.

| Message starts with | What happened | What to do first |
|---|---|---|
| `N file(s) do not match any known layout` | A raw file's columns or types differ from the two known layouts (e.g. a column renamed or retyped in a new export) | Look at the file it names and the "found / expected" lines. Decide with the data owner whether it is a new layout to support or a broken export. Until then, Adwoa keeps the last good tables |
| `header … != expected` | A CSV (promotions or corrections) changed its columns | As above, for the CSV |
| `Unknown event types` | A new event name appeared; it would silently drop out of the funnel | Find out what the new name means; add it to the mapping only once confirmed |
| `N of M corrections (x%) cannot be applied` | More than 1% of Finance's list is unusable | Look at `lake.kk.corrections_quarantine` (reason per row). Send the list back to Finance. **Do not raise the limit for a real run** (`--max-unusable-pct` is for the 2% dev sample only) |
| `Reconciliation does not add up` | Curated rows differ from what the rules leave: something was lost or duplicated | Treat as an incident. Do not publish numbers from this run. Compare with the previous run's reconciliation rows |
| `product_id(s) appear more than once` | The catalogue has duplicate products | Ask the catalogue owner; joins would double-count |

## 5. Re-run one month safely

```powershell
docker compose exec spark spark-submit /home/jovyan/work/jobs/run_all.py --copy history --month 2025-11
```

- **What it touches:** only that month's rows in `order_lines` and `events` (selected by order/event
  time, not by export file), Finance's corrections for that month, the promotions in `promo_performance` whose window or
  comparison days touch that month, and `products` / `promotions` only if their source files changed.
  Other months' files are not rewritten.
- It reads clickstream files that arrived up to 7 days after the month ended (late events).
- **Check after:** the run is `ok`; in `ops.py history --table order_lines` the newest snapshot's
  `total` equals the total before the rerun (a rerun replaces, never adds). For proof row by row,
  run `month_rerun_check.py mark --month <month>` before the rerun and `compare --month <month>` after it:
  it compares the month's rows with the version before, and checks every other month is untouched.
- **Do not** run a month rerun with `--copy dev` on the history tables: `dev` and `history` share
  the same tables, and you would mix the 2% sample into the real data.

## 6. Roll a table back to a known-good version

**When:** bad data was published and you need Adwoa back on the last good numbers now, e.g. a wrong
corrections list was applied. **When not:** if simply re-running the right command fixes it (prefer
that: it keeps history moving forwards), or if the good snapshot has been expired.

1. Find the last good snapshot (time and operation tell you which run wrote it):
   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py history --table order_lines
   ```
2. Preview (changes nothing):
   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py rollback --table order_lines --snapshot <id>
   ```
3. Roll back:
   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py rollback --table order_lines --snapshot <id> --yes
   ```
4. **Rebuild what depends on it**, or it will still show the bad numbers:
   ```powershell
   docker compose exec spark spark-submit /home/jovyan/work/jobs/build_promo_performance.py --copy history
   ```
5. Record what you did (time, table, from snapshot, to snapshot, why) for the post-mortem.

**Watch out:** rolling `order_lines` back to a snapshot *before* the corrections were applied also
removes the corrections. Re-run `apply_corrections.py --copy history` afterwards if they were good.
Snapshots are kept for at least 7 days and the last 10 are always kept (`maintain_tables.py`).
Older ones cannot be rolled back to, except the bookmarked ones below.

### 6a. An auditor asks what Finance's corrections changed

Every correction run that changes lines bookmarks `order_lines` just before and just after
(`corr_<month or all>_<time>_before` / `_after`, kept 2 years, never expired by maintenance).

```powershell
# newest correction run: lines, discount and delivered sales before vs after, by reason and promotion
docker compose exec spark spark-submit /home/jovyan/work/jobs/audit_corrections.py --copy history
# a specific run (the report lists every bookmark)
docker compose exec spark spark-submit /home/jovyan/work/jobs/audit_corrections.py --copy history --tag corr_202603_20261217T052022Z_before
```

The report is saved in `work/audit/`. To roll `order_lines` back to a bookmark, use its snapshot id
(listed in the report) with section 6.

## 7. Clean up after a failed write (orphan files)

A killed write can leave data files that no table version uses ("orphan files"). They are
harmless to readers (no version points at them) but take disk space. Only clean up **when no job
is running**; the helper refuses otherwise.

```powershell
# dry run: lists what would be deleted (nothing changes); <table> = events, order_lines, ...
docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py orphans --table <table> --hours 0.25
# delete them
docker compose exec spark spark-submit /home/jovyan/work/jobs/ops.py orphans --table <table> --hours 0.25 --yes
```

How it decides: it lists every data file in the table's folder, removes every file that **any**
snapshot still uses, and keeps only files older than `--hours` (at least 0.25), so a write that is
still running is never touched. What is left was written by a write that never committed.

- **Which table:** the one the killed step was writing. `ops.py runs` shows the DEAD run's last
  step; the run's summary in `work/runs/` shows the last `START <job>` before it:
  `load_order_lines` or `apply_corrections` → `order_lines`; `load_events` → `events`;
  `build_promo_performance` → `promo_performance`.
- **When:** only once `--hours` has passed **since the kill**. Leftover files are as young as the
  kill, so a check run sooner skips them and reports 0 without proving anything. Killed at 09:25 →
  `--hours 0.25` at 09:40 or later.
- **If it prints `WAIT: …`:** unused files exist that are still too new to delete, almost always the
  leftovers of the killed write. Nothing was deleted; run it again after the time it gives.

Iceberg's own orphan procedure (used by the weekly `maintain_tables.py`, together with compaction
and snapshot expiry) refuses anything younger than 24 hours, which is why the helper exists:
`docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --copy history`.

## 8. Known risks

- **Between steps, tables can disagree for a short time.** A full or month rebuild reloads
  `order_lines` (discounts back to the raw export) and re-applies the corrections about 10–25 s later.
  If a run is killed in between, `order_lines` shows uncorrected discounts for that scope until the
  run is repeated (section 3, step 4). Each table on its own is never half-written.
- `promo_performance` is rebuilt at the end of every full run (a month run recomputes only the
  promotions whose window or comparison days touch that month); if a run dies before that step it
  shows the previous run's figures.
- A month run reloads products and promotions only if their source files changed (fingerprint
  stored on the table). After editing the promotion calendar, run a full rebuild or `load_reference.py`.
- `dev` and `history` load into the same tables (section 5).
- Time travel only reaches snapshots that have not been expired (section 6).

## 9. After an incident or drill

Within a day, write a blameless post-mortem from `postmortems/TEMPLATE.md` as
`postmortems/<date>-<what-happened>.md`. Save the raw evidence you looked at (output of
`ops.py runs` and `ops.py history`, the `PIPELINE STOPPED` message, counts before and after) in
`work/drills/<date>-<what-happened>/`, and name the run summaries in `work/runs/` that belong to it.
Then add a line below for anything this runbook got wrong.

## Changes to this runbook

| Date | Change | Why |
|---|---|---|
| 2026-12-16 | First version | Written before the drills |
| 2026-12-16 | Section 7: own orphan clean-up (`ops.py orphans`), minimum age 15 min | Rehearsal: Iceberg's procedure refuses ages under 24 h |
| 2026-12-16 | Section 1: `docker stats` finds the container itself | The old container name depended on the folder name and would fail in a fresh clone |
| 2026-12-17 | Section 6a: audit report and correction bookmarks | Improvement: before/after evidence must survive snapshot expiry |
| 2026-12-17 | Section 8: month runs recompute only affected promotions; reference reload only on change | Month rerun work cut to meet the 3-minute target |
| 2026-12-17 | Section 9: where post-mortems and drill evidence go | So whoever handles the next incident finds them from the runbook |
| 2026-12-17 | Sections 1 and 5: rebuild timings after tuning; what a month run touches; row-by-row check | The month check found the reconciliation counting app orders by the uncorrected time (fixed); section 5 described the month run as it was before tuning |
| 2026-12-18 | Section 7: which table to clean (from the DEAD run's last step) and when (once `--hours` has passed since the kill); example commands use `<table>` | Practice drill on a fresh clone: the first check ran too soon, on the wrong table, and reported 0 files without proving anything (details in section 7) |
| 2026-12-19 | Section 7: `ops.py orphans` now prints `WAIT: …` when unused files are too new to delete | Self-run drill of 19 Dec: the clean-up check ran 9.5 minutes after the kill, under the 15-minute minimum, and reported 0 files, the same trap as the practice drill of 18 Dec. The tool now says when to run again instead of relying on the operator to remember |
| 2026-12-19 | Section 4: earlier steps of a stopped run may already have written | Self-run drill 2 of 19 Dec: the order-lines step had committed before the events step stopped; the old wording said the tables were unchanged |
| 2026-12-20 | Section 3: the next job warns about earlier runs that never finished | Hygiene review: a killed run was only found when someone ran `ops.py runs` |
