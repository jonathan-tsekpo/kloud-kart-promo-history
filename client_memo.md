# Memo to Nana

**From:** Jonathan Tsekpo
**Date:** 17 December 2026
**Subject:** What two years of promotions really did

## What I found

All 74 promotions sold more to ordinary customers in their two hours than the same hours on comparable ordinary days: typically about **17 times** the usual revenue; the weakest, Black Friday 2024, 1.7 times. Four of the five weakest ran in a month's last days with about 70% of their sales still unconfirmed, so they probably did better than they look.

The old report could not be trusted. The most serious reasons:

- **One bulk buyer is 35% of all revenue**, so whether they ordered during a promotion decided much of its result. They now count in sales totals but separately from promotion results.
- **App orders were stamped an hour late** from March 2025 to April 2026 (about 43% of orders in those months).
- **November 2025, including Black Friday, was sent twice.**
- **The app did not record the 25% discount on FS2603A** (March 2026), overstating its sales by about 307,000 cedis; Finance's corrections fix it exactly.
- **The old report** showed no page views after July 2025 and counted returned and undelivered orders as sales.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Results per promotion against ordinary days | Done, 74 | Two independent methods agree to the pesewa |
| Finance's corrections, before and after on request | Done, with a two-year audit trail | Discount on affected lines: 0 before, 347,582.51 cedis after |
| Full rebuild under 20 minutes | Met: 12–17 min | Timed runs |
| One month under 3 minutes, others untouched | Met: 2–2.5 min (4.5 on one slow morning) | Timed runs; other months checked row by row |
| 90 days by day and category; reason on corrected lines | Done, history not rebuilt | All 1,884 lines carry reason and date |
| Do you need a multi-machine system? | Answered below | Measured at today's volume and double |

## What I recommend

- **Do not pay for a multi-machine system for this work.** One ordinary computer gave the same results in under a minute, at today's volume and at double. Reconsider when it runs short of memory, which every run records.
- **Judge month-end promotions a month later**, once orders settle.
- **Decide whether bulk sales count toward promotions.**
- **Ask the data senders** to stop re-sending periods and check the payment system's clock; **ask Finance** about five refunds whose orders do not exist.

## What I could not stand behind

- Whether promotions pay for themselves: these are extra sales, not profit. That needs product costs, which the data lacks, and a check of whether customers just bought earlier.
- How unconfirmed month-end orders end up; triple today's volume (measured up to double only).
- Why every job ran twice as slow on the morning of 17 December.
- Whether 12–13 July 2025 was an outage, and what the 11,637 zero-price lines are (probably free gifts).
