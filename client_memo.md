# Memo to Nana

**From:** Jonathan Tsekpo
**Date:** 17 December 2026
**Subject:** What two years of promotions really did, and what it takes to keep the numbers right

## What I found

Every one of the 74 promotions sold more to ordinary customers in its window than in the same hours on comparable ordinary days. A typical promotion brought in about **17 times** the usual revenue for those hours; the weakest, Black Friday 2024, 1.7 times. Four of the five weakest ran in a month's last days, while about 70% of their orders were still unconfirmed, so they probably did better than they look.

The old report could not be trusted. The most serious reasons:

- **One bulk buyer is 35% of all revenue.** Whether that one customer ordered during a promotion's two hours decided much of its result. Their orders are now kept in sales totals but reported separately from promotion results.
- **App orders were stamped an hour late** from March 2025 to April 2026. About 43% of orders in those months were judged against the wrong hour.
- **November 2025, including Black Friday, was sent twice**, which doubles the month if counted naively.
- **The app failed to record the 25% discount on promotion FS2603A** (March 2026). Uncorrected, its sales are overstated by about 307,000 GHS; Finance's corrections fix it exactly.
- **The website renamed page views in July 2025**, so the old report showed zero views since. It also counted returned and undelivered orders as sales.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Views, cart adds, purchases, orders and revenue for every promotion, against comparable ordinary days | Done, 74 promotions | Same answers from two independent methods, to the pesewa |
| Finance's corrections applied, with before and after on request | Done, plus a two-year audit trail | Before: 0 GHS discount on the affected lines; after: 347,582.51 GHS |
| Rebuild all history in under 20 minutes | Met: 12–17 minutes | Several timed runs |
| Reprocess one month in under 3 minutes without touching the others | Not reliably: under 2 minutes on 16 December, about 4 minutes on 17 December | Repeated runs; cause of the slowdown not found |
| Last 90 days by day and category; a reason on every corrected line | Done, without rebuilding the history | All 1,884 corrected lines state their reason and date |
| Whether you need a large multi-machine system | Answered below | Measured at today's volume and double |

**Beyond the brief:** the data as it was before each correction is kept for two years, so Finance can show an auditor exactly what changed, long after routine clean-up.

## What I recommend

- **Do not pay for a multi-machine system for this work.** One ordinary computer produced the same results in under a minute, at today's volume and at double. The point to reconsider is when it runs short of memory, which every run records.
- **Judge month-end promotions about a month later**, once orders settle. 12 promotions still include unconfirmed orders.
- **Decide whether bulk sales should count toward promotions.** Today they are shown separately.
- **Ask the data senders** to stop re-sending periods, and to check the payment system's clock.
- **Ask Finance to check five refund corrections** whose order numbers do not exist.

## What I could not stand behind

- The final outcome of unconfirmed month-end orders.
- Triple today's volume: measured up to double only; triple is an estimate.
- Why the monthly reprocessing slowed down on 17 December.
- Whether 12–13 July 2025 was an outage or lost data, and what the 11,637 zero-price order lines are (they look like free gifts).
