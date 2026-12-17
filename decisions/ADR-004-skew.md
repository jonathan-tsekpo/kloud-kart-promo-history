# ADR-004: Even out the skewed write by moving events once by day, and accept the remaining read skew from the old monthly files

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Jonathan Tsekpo

> DRAFT for review. Built from Jonathan's decision (16 Dec 23:50, options c + a) and recorded stage reports only.

## Context

The clickstream arrives in two shapes (My record, history copy):

- **Old layout:** 30 large files filed by month, September 2024 to July 2025, holding 35,338,244 events.
- **New layout:** 9,199 daily-arrival files, July 2025 to October 2026, holding 72,585,144 events.

On average an old file therefore holds about 1.18 million events and a new one about 7,900, roughly 150 times fewer (Inference, from the counts). Spark gives each file (or each large piece of one) to one task. So in any stage that reads the raw clickstream, a few tasks get far more work than the rest, and the stage waits for the slowest. That is skew.

The stage reports show it every time (My record, `work/measure/stages_*.txt`):

| Stage (job) | Tasks | Task time p50 | p95 | Max |
|---|---|---|---|---|
| Read + de-duplicate, promotion job from raw (untuned) | 303 | 0.40 s | 10.78 s | 39.86 s |
| Read + de-duplicate, full rebuild, before the fix | 303 | 0.80 s | 51.50 s | 86.55 s |
| Table write, full rebuild, before the fix | 24 | 55.05 s | 89.02 s | 93.98 s |

With skew present, the full rebuild took 1,591 s, against a 20-minute target.

There is also skew in the *keys*, found after the decision by reading the data generator and confirmed in the data (data_findings F-01, F-17):
- one customer has 35% of all revenue;
- two products have 14.4% and 11.6% of all events.

In this pipeline neither creates uneven work. Products and promotions are joined as small lookups sent to every task, and no step groups or joins by customer, so the hot keys never land on one task. A future job that joined events to orders by customer, or grouped by product before aggregating, would meet them.

## Decision

We even out the work after the read: events are moved once, grouped by day, and each day is written by its own task (ADR-002, tuning H4). We accept the skew that remains in the read stage, which comes from the old monthly files, and document its cost, because both targets are met with it in place.

## Alternatives considered

### Alternative A: Split large files into smaller read pieces

- **How it would work:** Lower `spark.sql.files.maxPartitionBytes`, so each big old file is read by several tasks instead of one.
- **Why it is attractive:** One setting. It attacks the read skew directly and needs no code change.
- **Why rejected:** Not measured. Both targets were already met, and the deadline left no room for another measured run. It also raises the task count for the 9,199 tiny files' stages, the overhead the listing fix (H2) had just removed. Kept as the first thing to try if the read stage becomes the bottleneck.

### Alternative B: Rewrite the old raw files into smaller ones

- **How it would work:** Copy the 30 old monthly files once into many smaller files and read those instead.
- **Why it is attractive:** Fixes the cause permanently for every job that reads the old history.
- **Why rejected:** The raw exports are the evidence and are never modified, moved or deleted. A rewritten copy would be a second, untrusted version of the source, and it doubles storage for 11 months of history.

### Alternative C: Do nothing

- **How it would work:** Keep the default write, which shuffles all events twice.
- **Why it is attractive:** No change, no new coupling between code and table settings.
- **Why rejected:** Measured: the full rebuild was 1,591 s, over target, and the write stage ran with 24 tasks of about 55 s each.

## Consequences

- **What this buys:** Measured after the fix (My record, same rebuild, cold run):

  | Stage | Tasks | Task time p50 | p95 | Max |
  |---|---|---|---|---|
  | Read + de-duplicate | 303 | 0.28 s | 14.11 s | 25.28 s |
  | Table write | 159 | 7.16 s | 12.87 s | 16.15 s |

  The slowest read task went from 86.6 s to 25.3 s, and the write went from 24 tasks of about 55 s to 159 tasks of about 7 s. The whole rebuild went from 1,591 s to 742.6 s (warm median 736.7 s).
- **What this costs:** The read stage is still skewed (p50 0.28 s against max 25.28 s). A few big old files still set its pace, and each new job that reads the raw clickstream will show the same pattern.
- **What it costs the client if I am wrong:** If the old history grows, for example a back-fill of earlier years in the old format, the read stage grows with its biggest files rather than with total volume, and the rebuild margin shrinks.
- **What would make me revisit this:**
  - The read stage becomes the longest part of the rebuild.
  - More data arrives in the old monthly format.
  - The rebuild at a larger volume misses target (at 2× it took 2,740.9 s).
  - A new job joins or groups large tables by customer or product, where the hot keys of F-01 and F-17 would put a third of the work on one task.

  The first step would then be Alternative A, measured.

## What this survives

- **Twice today's volume:** the even write holds (one task per day). The rebuild at 2× is over target for other reasons (Spark at 2×, see ADR-001).
- **A busy day such as Black Friday:** a day roughly twice as large as normal makes its write task roughly twice as long. That is bounded by one day's size, not by a whole month.
- **A month rerun:** reads that month's files only. An old-layout month has a few big files (30 files over 11 months), so its read is a handful of long tasks. The measured month (November 2025, new layout) took 1.8 minutes; an old-layout month rerun has not been timed.
