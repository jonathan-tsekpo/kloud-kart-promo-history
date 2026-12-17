# Improvement beyond the brief: Corrections the auditor can always check

> DRAFT for review (2026-12-17). Built from Jonathan's choice (17 Dec 00:06, option a). Results marked **TO MEASURE** come from the demonstration runs.

## The problem it solves

The brief asks that Finance's corrections can be shown before and after "when an auditor asks" (Brief fact). The pipeline does that with time travel: every write keeps an older version of the table. Earlier, the corrected lines read 0.00 GHS of discount and 1,228,485.46 GHS of delivered sales before the correction, against 347,582.51 and 921,359.65 after (My record).

But old versions do not live forever. The maintenance job cleans up versions older than 7 days, keeping the last 10, so the tables do not grow without limit. A busy week of reruns can also push the version from before the corrections out of those 10. Auditors usually ask weeks or months later. By then the "before" numbers would be gone, and Kloud Kart could no longer show what the corrections changed. That is exactly the question the brief says must be answerable.

## What I built

1. **Named bookmarks on every correction run** (`work/jobs/apply_corrections.py`). Each time the corrections actually change lines, the order-lines table is tagged twice:
   - `corr_<month or all>_<time>_before`, just before the change;
   - `..._after`, just after it.

   A tagged version is kept for 2 years, however much cleaning happens in between. Untagged versions are still cleaned normally.
2. **A one-command audit report** (`work/jobs/audit_corrections.py`). It lists every correction bookmark. For one run (the newest by default) it shows, by correction reason and promotion: lines changed, discount before and after, delivered sales before and after. It saves this to `work/audit/corrections_<tag>.md`. It is read-only and shows totals only, no customer data.
3. **Maintenance reports the bookmarks** (`work/jobs/maintain_tables.py`). It now counts tags before and after cleaning. It also takes `--expire-days` and `--retain-last`, so the protection can be demonstrated with an aggressive clean-up on the 2× test tables.

**Demonstration (TO MEASURE):**
1. Rerun March on the real tables, which creates a bookmark pair.
2. Produce the audit report. The totals should match the figures above.
3. On the separate 2× tables, clean up everything except the newest version.
4. Show the audit report still works from the bookmarks, while an ordinary old version is gone.

## What it is worth to Kloud Kart

- **Finance and the auditor:** "what did the corrections change?" has a one-command answer for 2 years, not 7 days, without anyone remembering to save anything.
- **Nana:** the corrected FS2603A figure (−307,125.81 GHS of delivered sales once its missing discount is recorded) stays provable. A number Kloud Kart cannot show the working for is a number an auditor will not accept.
- **Operations:** routine clean-up stays safe to run. It can no longer destroy audit evidence by accident.

## What it cost

- **Build:** about 1 hour, including a local test of the audit query on invented data. The Iceberg bookmark commands were first run on the lab machine (TO MEASURE).
- **Storage:** each bookmark keeps the files of its version alive for 2 years. The order-lines table is about 86 MB in total (My record, check_tables), so a pair per correction run is small. Many full rebuilds with corrections would add up, and the retention period is the setting to revisit.
- **Run time:** two extra metadata commits per correction run that changes lines, and none otherwise (TO MEASURE: the March rerun stays under 3 minutes).
