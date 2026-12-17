# Run summaries

Every pipeline job writes one JSON file here when it starts and updates it as it goes:
`<start time UTC>_<job>_<data copy>_<scope>.json` (scope is `all` or a month, `YYYY-MM`).

Each file holds the job's status (`running`, `ok`, `failed`), every step with its duration and
counts, the Spark application id, any settings passed with `--conf`, the table namespace, and for
a failed run the error. `ops.py runs` reads them; a file still marked `running` with no live job
is reported as `DEAD` (a killed run).

All runs are kept, including failures, because the reports cite them by name:

- `dev` runs: rehearsals on the 2% sample;
- `history` runs: the evidence in `runtime_report.md` and `data_findings.md`;
- `x2` runs: the 2× scale test, written to separate tables (`lake.kk_x2`).

Failed runs are the record of bugs found and fixed. The log of what each fix was is in the commit
history and in `runtime_report.md` (tuning rows H1–H5).
