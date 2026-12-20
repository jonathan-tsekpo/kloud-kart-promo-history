# Run summaries

Every pipeline job writes one JSON file here when it starts and updates it as it goes:
`<start time UTC>_<job>_<data copy>_<scope>.json` (scope is `all` or a month, `YYYY-MM`).

Each file holds the job's status (`running`, `ok`, `failed`), every step with its duration and
counts, the Spark application id, any settings passed with `--conf`, the table namespace, and for
a failed run the error. `ops.py runs` reads them; a file still marked `running` with no live job
is reported as `DEAD` (a killed run).

All runs are kept, including failures: the reports cite them, and the failures are the record of
the bugs found and fixed (table at the end). Copies: `dev` = rehearsals on the 2% sample;
`history` = the evidence in the reports; `x2` = the 2× scale test (separate tables, `lake.kk_x2`);
`drill` = the column-change drill's test copy. Below, files are named by their start time; the rest
of the name follows it in the folder.

## Fields added on 20 Dec 2026

- `failed_after_step`: the last step a failed run finished, so the record is readable on its own.
- `unfinished_earlier_runs`: earlier runs of the same job and scope still marked `running` when this
  run started (a killed run; the job also prints a warning).
- One key style: correction quarantine counts are now `quarantined_by_reason`, a list of
  `{"reason": ..., "rows": ...}`. Summaries written before 20 Dec list each reason as its own key
  (`"quarantined: no matching order line"`); the numbers mean the same.

## Which run backs which claim

| Claim (where) | Run files (start time, UTC) |
|---|---|
| Full rebuild, month layout, 906.2 s (`runtime_report.md`, full-rebuild table) | `20261216T095440Z` |
| Full rebuild, day layout, old events code, 1,591.0 s (same table; H4 "before") | `20261216T190448Z` |
| Full rebuild, H4 code: cold 742.6 s, warm 730.9 / 736.7 / 1,407.2 s (same table; H4 "after") | `20261216T195532Z`, `20261216T201340Z`, `20261216T202601Z`, `20261216T203837Z` |
| Full rebuild after the app-clock and bulk-buyer fixes, 992.9 s (same table) | `20261217T081055Z` |
| Full rebuild 2×, old events code, 2,663.0 s; with H4 code, 2,740.9 s (same table) | `20261216T155842Z`; `20261216T212634Z` |
| One month 2025-11, month layout, 127.6 s (month table) | `20261216T101738Z` |
| One month 2025-11 before H5: 347.2, 334.9, 344.0, 353.0 s (month table; H5 "before") | `20261216T210227Z`, `20261216T210831Z`, `20261216T211423Z`, `20261216T212024Z` |
| One month 2025-11 after H5: 101.4, 108.0, 106.1, 106.8 s (month table; H5 "after") | `20261216T233049Z`, `20261216T233239Z`, `20261216T233436Z`, `20261216T233631Z` |
| One month 2026-03 after H5: 174.6 s (16 Dec); 276.2, 272.2, 266.4 s (17 Dec morning) | `20261216T233827Z`; `20261217T052022Z`, `20261217T054723Z`, `20261217T055216Z` |
| November on the morning of 17 Dec, 228–265 s ("The 17 Dec slowdown", Caveats) | `20261217T055903Z`, `20261217T060752Z`, `20261217T061208Z`, `20261217T074059Z`, `20261217T074544Z` |
| One month after the reconciliation fix: 2026-03 143.5 / 143.4 / 142.3 s; 2025-11 130.1 / 128.5 / 134.0 s | `20261217T104334Z`, `20261217T104609Z`, `20261217T104842Z`; `20261217T102507Z`, `20261217T102959Z`, `20261217T103219Z` |
| One month 2026-07 / 08 / 09 during the mid-lab change: 173.4, 195.6, 141.3 s | `20261216T103959Z`, `20261216T104358Z`, `20261216T104947Z` |
| Promotion table from raw, Spark untuned 286.1 / 511.2 s; with listing setting 262.7 / 225.3 s (H2) | `20261216T140857Z`, `20261216T145318Z`; `20261216T135634Z`, `20261216T140109Z` |
| H1 dedup tuning runs (tuning table) | `20261216T121131Z`, `20261216T122054Z`, `20261216T123022Z`, `20261216T132951Z`, `20261216T134219Z` |
| H3 shuffle partitions: 310.9, 363.6 s (tuning table) | `20261216T141414Z`, `20261216T141943Z` |
| History server running: 750.3 s control run, excluded (Caveats) | `20261216T143204Z` |
| Promotion table from raw, Spark at 2×: 452.3, 510.4, 510.0 s (also ADR-001) | `20261216T152723Z`, `20261216T153558Z`, `20261216T154456Z` |
| H6 adaptive execution on / off (tuning table) | `20261217T094344Z`, `20261217T094852Z`, `20261217T095347Z`, `20261217T095828Z` |
| Layout experiment 1 (ADR-002; output `work/measure/layout_experiment_20261216T223820Z.txt`) | `20261216T223820Z` |
| Layout experiment 2, compression and small files (ADR-002; output `work/measure/layout_compression_20261217T100453Z.txt`) | `20261217T100453Z` |
| DuckDB / Spark promotion table cross-checks, 0 differing metrics | `20261216T120610Z`, `20261216T124018Z`, `20261216T230444Z`, `20261216T231801Z`, `20261216T234138Z`, `20261217T082804Z` |
| Mid-lab change: tables evolved (columns added, months → days); the counts in the new columns: see the 20 Dec `check_tables` row below | `20261216T103917Z` |
| Corrections applied on the history copy; before / after by time travel (printed output) | `20261216T105511Z`; `20261216T105858Z`, `20261216T110403Z` |
| Improvement (correction audit bookmarks): March rerun on history and on 2×, audits, maintenance (`improvement.md`) | `20261217T052022Z` (above), `20261217T052738Z`, `20261217T052516Z`, `20261217T053514Z`, `20261217T052627Z`, `20261217T053410Z`, `20261217T073953Z` |
| Dev rehearsals before the history load (149.1 s full run, 44.4 s month run) | `20261216T094147Z`, `20261216T095005Z` |
| Code check after the 18 Dec tidy-up, dev sample (README, "Tested on") | `20261218T103907Z` |
| Code check after the 20 Dec changes, dev sample into test tables (README, "Tested on") | `20261220T141643Z` |
| New columns proven: types, category filled per month, 1,884 lines with reason and date, 0 with only one | `20261220T142152Z` |
| Drill 1, killed month run (`postmortems/2026-12-19-killed-month-run.md`) | `20261219T100230Z` (killed, still says `running`), `20261219T100619Z` (rerun) |
| Drill 2, renamed column (`postmortems/2026-12-19-renamed-column.md`) | `20261219T101840Z` (stopped), `20261219T102044Z` (recovery run) |

## Failed runs: what failed, and the run that fixed it

| Failed run(s) | What failed | Fix | Corrected run |
|---|---|---|---|
| `20261216T092040Z` (dev) | Stopped on purpose: 5 of the 35 corrections in the dev sample were unusable (14.29%, limit 1%). Nothing was applied | Not a bug: the stop is the design (ADR-003). Dev runs since use `--max-unusable-pct 20`; real runs keep 1% | `20261216T092752Z` |
| `20261216T092752Z` (dev) | Corrections step, the MERGE into `order_lines`: Spark's planner failed because the rows to merge were still a query on the table being changed | The usable corrections are collected into a fixed table before the MERGE | `20261216T094147Z` |
| `20261216T222725Z` (layout experiment) | After the 500.7 s build of the monthly copy, the step comparing the two layouts' answers crashed: it sorted answers that contain a null category (`TypeError`). The arguments were fine; the bug was in the comparison | Null-safe sort key. The rerun reuses the monthly copy (row count check), so the 500 s build was not repeated | `20261216T223820Z` |
| `20261216T225631Z`, `225803Z`, `225940Z`, `230118Z`, `230256Z` (month runs) | Promotion step: replacing some promotions' rows with an overwrite-by-filter is refused by Iceberg (the rows share files). Every earlier step finished and committed | Replace the rows with a MERGE | see next row |
| `20261216T230854Z`, `231022Z`, `231157Z`, `231323Z`, `231455Z`, `231631Z` (month runs) | Promotion step again, now on the MERGE. The summary held only the Python wrapper, not the cause | The run summary now keeps the full error message, which showed the cause in the next row | see next row |
| `20261216T232508Z` (promotion step alone) | Spark's planner failed on the MERGE (same family as the corrections MERGE above) | The ≤74 recomputed rows are collected into a fixed table before the MERGE | `20261216T232731Z`, then `20261216T233049Z` onward |
| `20261217T093509Z` (month 2026-03) | Stopped on purpose by the reconciliation: 233,853 order lines stored, 233,863 expected. After the app-clock fix the loader filed app orders by the corrected time, but the reconciliation still counted them by the recorded time (`runtime_report.md`, Caveats) | Reconciliation counts by the corrected time | `20261217T104334Z` |
| `20261219T101840Z` (drill copy) | Stopped on purpose: a clickstream file with an unknown column layout (drill 2) | See the post-mortem | `20261219T102044Z` |

During every failure above the promotion table and the other tables stayed correct: the cross-checks
after them reported 0 differing metrics (`20261216T230444Z`, `20261216T231801Z`).
