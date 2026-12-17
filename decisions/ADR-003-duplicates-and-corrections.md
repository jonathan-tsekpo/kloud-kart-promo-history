# ADR-003: Keep the latest export of each order line, one copy of each event, and apply Finance's corrections as replacements with a 1% stop

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Jonathan Tsekpo

## Context

The exports deliver some records more than once, and Finance sends a separate list of fixes. Counted naively, both inflate the numbers Nana sees (data_findings F-03, F-05, F-14, F-15).

- **Order lines:** November 2025 was exported twice (file `export_date=2026-01-05`). That gives 220,811 order lines with two copies (My record, history). 189,799 copies are identical. 31,012 differ only in status, and always in a forward direction: pending → delivered 28,123, → cancelled 1,751, → returned 1,138. No two copies share an export time. Counted twice, November, including Black Friday 2025, is doubled.
- **Events:** a batch from February 2026 was re-sent. 429,495 event ids appear twice, and every pair is identical, in different files with different arrival dates (My record). Uncaught, it inflates 10–12 February, which are comparison days for promotion FS2602A.
- **Corrections:** Finance's list has 1,891 rows (My record).
  - 1,886 fix the app's missing discount on promotion FS2603A. They cover 1,884 lines; 2 rows are listed twice with the same value.
  - 5 complaint refunds point at order numbers that do not exist (8 digits where orders have 7).
  - Applied correctly, the corrections add 347,582.51 GHS of discount.
- The client also needs to show an auditor the numbers before and after the corrections (Brief fact), and a month must be reprocessable on its own (Brief fact).

## Decision

For each order line we keep the copy with the latest export time. For each event id we keep one copy, the earliest to arrive. Finance's corrections replace the recorded discount, in one atomic merge, and each corrected line records why and when (`correction_reason`, `correction_raised_on`). Corrections that cannot be applied are quarantined and listed, and the run stops before applying anything if more than 1% of the list is unusable for any reason.

## Alternatives considered

### Alternative A: Keep the earliest copy of each order line

- **How it would work:** Same de-duplication key, but keep the first export.
- **Why it is attractive:** The first export is "what we saw at the time", and the rule is equally simple.
- **Why rejected:** It throws away 31,012 status updates, mostly pending orders that were later delivered (28,123). November's sales would be understated, and Black Friday most of all, because its late-month orders were still pending at the first export.

### Alternative B: Choose by status rank (for example delivered over pending)

- **How it would work:** When copies differ, keep the one with the "most final" status.
- **Why it is attractive:** It never lets a pending copy win over a final one.
- **Why rejected:** It writes a business ranking into the pipeline that nobody gave us (is cancelled more final than returned?). Because the 31,012 changes only ever move forward, the latest export already gives the same result here, without inventing a rule.

### Alternative C: Drop the re-export file

- **How it would work:** Ignore `export_date=2026-01-05`.
- **Why it is attractive:** One line of configuration, and it removes exactly the duplicated month.
- **Why rejected:** It discards the same 31,012 updates as Alternative A, and only works for a re-export someone has already found. The next one would slip through.

### Alternative D: Count only unmatched corrections toward the 1% stop

- **How it would work:** Stop only if more than 1% of corrections point at no order line.
- **Why it is attractive:** It matches the problem actually seen (the 5 unmatched refunds) and is easy to explain.
- **Why rejected:** A file with shifted columns would make every row unreadable rather than unmatched. Everything would be quarantined, and the run would "succeed" while applying nothing.

### Alternative E: Separate limits for each kind of unusable correction

- **How it would work:** For example 1% unmatched, 0% unreadable, 0% conflicting.
- **Why it is attractive:** It is more precise about which problem is acceptable.
- **Why rejected:** More rules to explain, test and put in the runbook, for no case we have seen.

### Alternative F: Keep the reason for each correction in a separate table

- **How it would work:** order_lines stays as it is; a side table lists the corrected lines and why.
- **Why it is attractive:** No schema change on the big table.
- **Why rejected:** Someone reading a line does not see that it was changed, or why, unless they know to join the side table. Finance asked that every corrected line say why.

## Consequences

- **What this buys:**
  - Every order line and event is counted once. Reconciliation shows every removed row with its reason (data_findings).
  - Corrections as replacements are safe to run again: the 2 repeated rows change nothing. Applied additively, they would have added 230.00 GHS of discount too much (My record).
  - A rerun of a month re-applies that month's corrections in the same run. March 2026: 1,884 lines re-applied by the merge, and the month's rows afterwards identical to the full rebuild, row by row (My record, `month_rerun_check.py`).
  - An auditor can see both versions. At the snapshot before the corrections, the 1,884 lines carry 0.00 GHS of discount and 1,228,485.46 GHS of delivered net revenue; afterwards, 347,582.51 and 921,359.65 (My record, time travel).
- **What this costs:**
  - "Latest export wins" trusts the export time. A late re-export of *older* data would override newer data.
  - Events are de-duplicated within a day (ADR-002), so a duplicate arriving with a different timestamp would not be caught by the write. Reconcile counts one row per event id independently and stops the run if that ever happens.
  - The 5 complaint refunds stay unapplied until Finance fixes their order numbers. Two would match if the first digit were dropped; we do not guess.
  - The 1% stop can halt a whole run over a bad correction list. The dev sample stopped at 14.29% (5 of 35 rows) and needed `--max-unusable-pct 20` to rehearse.
- **What it costs the client if I am wrong:**
  - If a later export can be older than the data it replaces, some statuses would go backwards: sales understated for those lines.
  - If a real duplicate event had a different timestamp, the run would stop rather than double-count. The cost is a stopped run, not a wrong number.
- **What would make me revisit this:**
  - Finance or the exporter says export times are not reliable.
  - A status ever moves backwards between two exports.
  - Finance starts sending corrections as amounts to add, not values to set.
  - Two years of correction bookmarks turns out too short for the auditor, or too costly in storage. (The original revisit point, "before" numbers lost when snapshots expire after 7 days, was acted on 17 December: every correction run now bookmarks the versions before and after for two years; improvement.md.)

## What this survives

- **The same file arriving twice:** latest export wins and duplicate events collapse, so counts are unchanged (reconciled).
- **A rerun of the whole pipeline or one month:** corrections are re-applied as replacements; the repeated rows add nothing.
- **A correction list with shifted or broken columns:** the rows are unreadable, more than 1% is unusable, and the run stops before applying anything. The list is in `corrections_quarantine`.
- **A run killed mid-merge:** the merge is one atomic commit, so lines are either all corrected or all not (runbook §3).
- **An auditor's question months later:** each correction run's before and after versions are bookmarked for two years and survived an aggressive clean-up on the 2× test tables (improvement.md).
