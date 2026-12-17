# Drill and incident evidence

One folder per incident, `<date>-<what-happened>/`, holding the raw evidence a post-mortem relies on:
the output of `ops.py runs` and `ops.py history`, the `PIPELINE STOPPED` message, and counts
before and after recovery. The post-mortems themselves are in `postmortems/` (repository root), and the
procedure is in `runbooks/recovery.md` section 9.
