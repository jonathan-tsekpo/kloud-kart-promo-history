# Post-mortem: renamed column in a new clickstream export (self-run rehearsal of drill 2)

- **Date of incident:** 2026-12-19, 10:18–10:25 UTC
- **Written:** 2026-12-19 (within a day of the incident)
- **Author:** Jonathan Tsekpo
- **Blameless:** this describes what the system and the process did, not who did what.

## Summary

A self-run rehearsal of drill 2: no instructor drill had been run. A new clickstream file for 15 November
2025 arrived with one column renamed (`event_type` became `event_name`). The November rerun stopped at the
layout check before writing any event, naming the file and printing the columns found against the columns
expected. Once the file was removed, the rerun passed the reconciliation.

## Impact

- **events:** none. The run stopped before the events write; readers kept the last good version.
- **order_lines:** the earlier order-lines step of the same run replaced November with the same 220,811
  rows, from order files that had passed their own checks (total unchanged at 5,089,479).
- **promo_performance, reconciliation:** not reached by the stopped run.
- No wrong number was visible at any time.

## Detection

Immediate and automatic: `PIPELINE STOPPED: 1 file(s) do not match any known layout`, 101.7 s into the
run, at the first step that reads clickstream files. `ops.py runs` recorded the run as `failed`, with the
message and the last step (`START load_events`).

## Timeline (UTC)

| Time | What happened / what was done |
|---|---|
| 10:18:21 | New export file added to a linked copy of the history (`rehearse_column_change.py setup --kind rename`): 156,515 rows, `event_type` renamed `event_name`; the generator's files were not touched |
| 10:18:40 | `run_all.py --copy drill --month 2025-11` started |
| 10:20:21 | `PIPELINE STOPPED` at the layout check: file named; found and expected columns printed |
| 10:20:24 | `ops.py runs`: `failed`, same message, last step `START load_events` (runbook section 2) |
| 10:20:25 | Problem file removed with the linked copy (`teardown`); the original history untouched |
| 10:20:44 | November rerun on the real history |
| 10:24:45 | Rerun OK in 240.5 s; reconciliation passed (events 4,670,547 raw = curated; corrections 1,884 applied, 5 quarantined) |

## What we did

Followed `runbooks/recovery.md` section 4 (the pipeline stopped on purpose): read the message, compared the
found and expected columns, and did not change the code to make the message go away. In a real incident the
next step is to agree with the data owner whether this is a new layout to support or a broken export.
Here the change was ours, so the file was removed and the month rerun (section 5). Evidence:
`work/drills/2026-12-19-column-change/` (`0-` to `4-`), run summaries
`work/runs/20261219T101840Z_run_all_drill_2025-11.json` (stopped) and
`work/runs/20261219T102044Z_run_all_history_2025-11.json` (recovery).

## What went well

- The check caught a one-column change in one file among about 9,200, before anything was written.
- The message named the file and printed both column lists, so the change was visible without opening the file.
- Recovery was the ordinary month command; the reconciliation confirmed the result.

## What went badly, or was luck

- The message lists the expected columns of both known layouts, so the reader has to find the one
  difference by eye: 12 columns found against two lists of 11 and 12.
- The runbook said "the step that stopped wrote nothing, so the tables are still the last good version".
  True for the step, but an earlier step of the same run (order lines) had already committed. Its rows were
  correct, because its files passed their own checks, but the wording could make an operator think nothing
  at all had changed.

## Actions taken

| Action | Owner | Done? | Where (commit, file, runbook section) |
|---|---|---|---|
| Runbook section 4 now says earlier steps of the same run may already have written, and why their data is still good | Jonathan Tsekpo | Done | `runbooks/recovery.md` section 4 and its change log |
| The rehearsal tool is in the repository, so this drill can be repeated with a renamed, retyped or added column without touching the generator's files | Jonathan Tsekpo | Done | `work/drills/rehearse_column_change.py` |
| Show only the differing columns in the layout message | Jonathan Tsekpo | Not done | Considered; the full lists already identify the change, and changing the check's output was not worth the risk before submission |
