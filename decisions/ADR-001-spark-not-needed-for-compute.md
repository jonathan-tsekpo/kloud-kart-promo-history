# ADR-001: Kloud Kart does not need distributed processing for this workload today or at triple; one machine is enough until it runs out of memory

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Jonathan Tsekpo

## Context

Nana asked for a straight answer: does Kloud Kart need distributed processing for this work at today's volume and at triple it, and what would the cheaper alternative have been (Brief fact)?

Adwoa's current tool, a Pandas script on a laptop, cannot do the job at all (My record, 2 CPU / 2 GB "laptop" container):

| Share of today's volume | Result | Peak memory |
|---|---|---|
| 2% | finished in 81.9 s | 1,533 MiB |
| 2.5% | finished in 72.2 s | 1,822 MiB |
| 3% and above, up to 100% | killed, out of memory | 2,048 MiB limit |

So *something* has to change. The question is whether that something must be a distributed engine (Spark) or whether a better single-machine tool is enough.

We tested the same job, raw exports in and the 74-row promotion table out, on a single-machine engine (DuckDB 2.0.1) in the same 2 GB laptop container, and on Spark 4.1.2 in the 4 CPU / 6 GB container. Both gave the same answer (74 promotions, every figure within 0.01 GHS). The generator stops at 2× today's volume (My record: `--scale must be between 0.001 and 2.0`), so triple is inferred from the 1× → 2× trend, not measured.

## Decision

We conclude that Kloud Kart does not need distributed processing for this workload at today's volume, and very likely not at triple, because one machine computes the promotion results faster than Spark on twice the hardware. We would change only when that machine runs short of memory (on the 2 GB laptop: measured at 2× with a peak of 1,648–1,708 MiB, My record; about 3× today by a straight line through 1× and 2×, Inference), and we keep the table format's guarantees (all-or-nothing writes, before/after versions for the auditor, one-month reruns) whichever engine does the computing.

## Alternatives considered

### Alternative A: Spark, as built in this lab, as Kloud Kart's engine

- **How it would work:** The pipeline in this repository: Spark on a 4 CPU / 6 GB machine writing the curated tables.
- **Why it is attractive:**
  - It meets both targets at today's volume: full rebuild median 736.7 s (12.3 min), one month 106.8 s (1.8 min) (My record).
  - The same engine scales out to more machines if volume grows far beyond triple.
  - It also does streaming, which the next phase (5B) may need.
- **Why rejected:** not as the reason to pay for distributed processing:
  - At today's volume it is slower than one machine on less hardware: 244.0 s median for the promotion job against 41.4 s (My record).
  - At 2× its full rebuild took 2,740.9 s (45.7 min), far over the 20-minute target on this machine.
  - Most of its time went to overhead (file listing, shuffles, many small tasks), not to the volume of data.

### Alternative B: Keep Pandas, made more careful (read fewer columns, one month at a time)

- **How it would work:** Adwoa's script, rewritten to stream through the data in chunks.
- **Why it is attractive:** Closest to what the team knows. No new tool.
- **Why rejected:** The current script dies at 3% of today's volume. Chunking the joins and the "4 nearest ordinary days" comparison by hand is fiddly new code, and a single-machine engine already does this reliably.

### Alternative C: A Spark cluster (more machines)

- **How it would work:** Run the same pipeline on several machines.
- **Why it is attractive:** It would bring the 2× rebuild back under target and has room to grow.
- **Why rejected:** No measured need. One machine already handles 2× in under a minute for the promotion job. A cluster adds cost, operations and skills Kloud Kart would pay for every month.

## Consequences

- **What this buys:** The numbers (My record unless marked):

  | Data size | Engine | Machine | Promotion job | Peak memory |
  |---|---|---|---|---|
  | 1× (107.9 M raw events) | Pandas | 2 CPU / 2 GB | out of memory | 2,048 MiB |
  | 1× | DuckDB | 2 CPU / 2 GB | **41.4 s** (median of 2 warm; cold 56.7 s) | about 1,556 MiB |
  | 1× | Spark, tuned | 4 CPU / 6 GB | 244.0 s (median of 2) | not captured (about 5.6 of 6 GB seen once) |
  | 2× (216.0 M raw events) | DuckDB | 2 CPU / 2 GB | **49.7 s** (median of 3) | 1,648–1,708 MiB |
  | 2× | Spark, tuned | 4 CPU / 6 GB | 510.0 s (median of 3) | not captured |
  | 3× | DuckDB | 2 CPU / 2 GB | about 55–60 s (Inference) | about 1,850 MiB (Inference) |

  The cheaper alternative: a single-machine engine on a laptop-sized machine instead of a distributed engine. That means no cluster, and the same answers.
- **What this costs:**
  - The single-machine test covered the promotion job, not the whole pipeline (atomic table writes, corrections with before/after, month reruns).
  - Doing all of that on one machine is not measured here (Open question: which single-machine engine can write and time-travel the same table format, and how fast).
  - Moving off Spark also means rewriting the pipeline.
  - The single-machine comparison job names and casts the columns it uses; it does not check every file against a declared schema as the pipeline does (the brief's rule for the pipeline). Its answers matched.
  - The costs of being right: staying on one machine keeps a simpler tool with less to learn and operate, but gives up an engine that can spread across machines. Growth well beyond triple would then need a migration rather than just more machines.
- **What it costs the client if I am wrong:**
  - If memory grows faster than our straight line, the 2 GB laptop fails before 3×, as Pandas did: suddenly, with no partial result.
  - The warning sign is peak memory, which every measured run records.
- **What would make me revisit this:** the flip point.
  - Peak memory of the single-machine job passes about 90% of the machine it runs on. On the 2 GB laptop that is about 1,850 MiB, inferred at about 3× today; on a 16 GB laptop it would be much later.
  - Kloud Kart needs answers faster than one machine gives them, for example minute-level freshness (5B).
  - Flipping would mean Spark on more hardware, not this 4 CPU / 6 GB container, which already missed the rebuild target at 2×.

## What this survives

- **Today's volume:** both approaches meet the brief's targets, and the single machine is about 6× faster on the promotion job (measured).
- **Double the volume:** single machine 49.7 s with about 340 MiB of memory to spare (measured).
- **Triple:** expected to fit with about 10% memory to spare (Inference from 1× and 2×; the generator cannot produce 3×).
- **The same answer either way:** 74 promotions, 14 metrics compared, every figure within 0.01 GHS at 1× and 2× (measured).
