# Post-mortem: <what happened, in a few words>

- **Date of incident:** YYYY-MM-DD, HH:MM–HH:MM UTC
- **Written:** YYYY-MM-DD (within a day of the incident)
- **Author:**
- **Blameless:** this describes what the system and the process did, not who did what.

## Summary

Two or three sentences: what broke, what Kloud Kart would have seen, how it was fixed.

## Impact

Which tables, which months, which numbers were wrong or unavailable, and for how long.
Whether any wrong number reached a reader.

## Detection

How we found out (a `PIPELINE STOPPED` message, `ops.py runs` showing `DEAD`, a reconciliation
mismatch, a person noticing), and how long after it started.

## Timeline (UTC)

| Time | What happened / what was done |
|---|---|
| | |

## What we did

The runbook steps followed (section numbers), with the commands and their results.
Evidence: `work/drills/<date>-<what>/` and the run summaries `work/runs/<…>.json`.

## What went well

## What went badly, or was luck

## Actions taken

| Action | Done? | Where (commit, file, runbook section) |
|---|---|---|
| | | |
