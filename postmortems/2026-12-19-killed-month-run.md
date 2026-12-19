# Post-mortem: month rerun killed during the events write (self-run rehearsal of drill 1)

- **Date of incident:** 2026-12-19, 10:02–10:41 UTC
- **Written:** 2026-12-19 (within a day of the incident)
- **Author:** Jonathan Tsekpo
- **Blameless:** this describes what the system and the process did, not who did what.

## Summary

A self-run rehearsal of drill 1: no instructor drill had been run. A one-month rerun of November 2025 was
killed with `pkill -9` four seconds after it started writing events, to imitate a crash. The table history
showed the half-finished write never became visible: events stayed at their last good version, and the only
table that changed (order lines) had finished its step before the kill. The same command was rerun and
passed the reconciliation. The clean-up check first ran too early to prove anything; it was repeated after
the 15-minute minimum, and the tool now warns when that happens.

## Impact

- **events:** none. The newest version stayed the one from 2026-12-17 10:50:21, older than the killed run
  (started 10:02:30). Total rows unchanged at 107,493,310.
- **order_lines:** November was replaced at 10:03:48 by the killed run's order-lines step, which finished
  before the kill. Same files, same rules, so the same 220,811 rows; total unchanged at 5,089,479.
- **promo_performance, reconciliation:** not reached by the killed run; refreshed by the rerun.
- No wrong number was visible to a reader at any time. November was not refreshed for about 6 minutes
  (10:04:45 to 10:10:25), and the tables stayed readable throughout.

## Detection

In a real incident, `ops.py runs` is the signal: the run summary still says "running" while no job is
running, so it is shown as `DEAD` with its last step. Here it was checked 27 seconds after the kill
(10:05:12): `DEAD`, last step `event types checked`, which names the step and so the table being written.

## Timeline (UTC)

| Time | What happened / what was done |
|---|---|
| 10:02:30 | `run_all.py --copy history --month 2025-11` started |
| 10:03:48 | Order-lines step committed November (220,811 rows replaced; total 5,089,479) |
| 10:04:41 | Last line printed: `event types checked`; the events write starts after it |
| 10:04:45 | Job killed with `pkill -9 -f run_all.py` |
| 10:05:12 | `ops.py runs`: `DEAD`, last step `event types checked` (runbook section 2) |
| 10:05:39 | `ops.py history --table events`: newest version 2026-12-17 10:50:21, before the run started (section 3) |
| 10:06:01 | `ops.py history --table order_lines`: newest version 10:03:48, the step that finished before the kill |
| 10:06:19 | Same command rerun (section 3) |
| 10:10:25 | Rerun OK in 246.2 s; reconciliation passed (events 4,670,547 raw = curated; corrections 1,884 applied, 5 quarantined) |
| 10:14:16 | Orphan check on `events`: 0 files. Ran 9.5 minutes after the kill, under the 15-minute minimum, so it could not see leftovers from the kill |
| 10:41:12 | Orphan check repeated 36 minutes after the kill: 0 unused files older than 15 minutes; `--yes` deleted 0 (10:41:36) |

## What we did

Followed `runbooks/recovery.md` sections 2 (did it finish?), 3 (recover from a killed run) and 7 (clean up
after a failed write), with the commands and outputs saved in `work/drills/2026-12-19-killed-run/`
(`0-` to `9-`). Run summaries: `work/runs/20261219T100230Z_run_all_history_2025-11.json` (the killed run,
still marked "running") and `work/runs/20261219T100619Z_run_all_history_2025-11.json` (the rerun).

## What went well

- `ops.py runs` identified the dead run and its last step at once, without opening any log.
- The table history proved the half-finished events write was invisible: readers kept the last good version.
- A step that finished before the kill (order lines) committed only correct rows, so nothing needed rolling back.
- The rerun was the ordinary month command; no special recovery code was needed. The reconciliation confirmed
  every raw row was accounted for.

## What went badly, or was luck

- **The first clean-up check ran too early** (9.5 minutes after the kill). The tool rightly leaves files
  younger than 15 minutes alone, so its "0 files" proved nothing. The same thing happened in the practice
  drill of 18 December, even though the runbook had been updated to say "wait 15 minutes after the kill".
  A rule that depends on remembering a time was not enough.
- **Luck:** the kill came about 4 seconds into the events step, which first reads and regroups 4.7 million
  events before writing files. The repeated check found no leftovers older than 15 minutes, so most likely
  no data file had been written yet (Inference). The clean-up therefore did not get to remove real
  leftovers in this rehearsal. Removing an unreferenced file was shown separately on a test copy with a
  simulated orphan (runtime_report.md, "Orphan clean-up").
- The rerun took 246.2 s, against 128–134 s for the same month on 17 December. It was not a timed run and
  other containers may have been running; not investigated.

## Actions taken

| Action | Owner | Done? | Where (commit, file, runbook section) |
|---|---|---|---|
| `ops.py orphans` now prints `WAIT: …` when unused files exist that are too new to delete, with the time to run again, so "0 files" cannot be mistaken for "nothing left behind" | Jonathan Tsekpo | Done | `work/jobs/ops.py` (`young_warning`); runbook section 7 and its change log |
| Runbook section 7 names which table to clean (from the dead run's last step) and when (15 minutes after the kill) | Jonathan Tsekpo | Done (18 Dec, after the practice drill) | `runbooks/recovery.md` section 7 |
| Clean-up repeated after the 15-minute minimum | Jonathan Tsekpo | Done | `work/drills/2026-12-19-killed-run/8-` and `9-` |
