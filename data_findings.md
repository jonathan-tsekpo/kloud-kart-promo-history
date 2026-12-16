# Data findings — Kloud Kart

> **DRAFT 2026-12-16.** Diagnosis figures are from the full two-year export (`history` copy).
> Curated-side counts from the full pipeline run on 2026-12-16 (`work/runs/20261216T095440Z_run_all_history_all.json`; table `lake.kk.reconciliation`).
> Handling rules decided 2026-12-16; implementation status in brackets.

## Summary

The exports cover 1 Oct 2024 to 30 Sep 2026. The storefront changed platform in July 2025, and
both feeds changed shape then: orders on 1 July, clickstream on 13 July. Most of the dangerous
problems are silent, meaning they produce believable numbers rather than errors. The three most
dangerous are: November 2025 orders exported twice (Black Friday double-counted); one promotion
(FS2603A) whose app orders recorded no discount (347,582.51 GHS of revenue that did not exist);
and a February 2026 batch of browsing events delivered twice, which makes ordinary days look busier
and a nearby promotion look weaker. The analyst's current report also shows zero views for every
promotion since the move, because the event names changed. Several things that look wrong are
fine, including the change of time stamp format, the new customer ID format and the 25% values in
Finance's corrections. Every figure below comes from scripts in `work/diagnosis/`; outputs are in
`work/diagnosis/out/history/`.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| **Order lines** — raw, all 25 export files | 5,310,290 | | 1,594,772 old layout + 3,715,518 new layout |
| After keeping the latest export of each line | 5,089,479 | −220,811 | November 2025 re-exported on 2026-01-05; earlier copy superseded (F-01) |
| Order lines outside 2024-10-01 .. 2026-09-30 | 5,089,479 | 0 | None found |
| Curated order lines (`lake.kk.order_lines`) | 5,089,479 | 0 | Matches the rules exactly (checked by `reconcile.py`) |
| **Clickstream events** — raw, all 9,229 files | 107,923,388 | | 35,338,244 old layout + 72,585,144 new layout |
| After removing exact duplicate events | 107,493,893 | −429,495 | February 2026 batch delivered twice (F-03). Matches the event count the generator printed. |
| After removing events outside the history window | 107,493,310 | −583 | 113 on 2024-09-30, 470 on 2026-10-01 (F-14) |
| Curated events (`lake.kk.events`) | 107,493,310 | 0 | Matches the rules exactly (checked by `reconcile.py`) |
| **Finance corrections** — raw | 1,891 | | 1,886 "promo discount not recorded on app orders", 5 "customer complaint refund" |
| After removing repeated rows | 1,889 | −2 | 2 order lines listed twice with the same value (F-13) |
| Quarantined: no matching order line | 1,884 | −5 | 8-digit order IDs; orders use 7 digits (F-12) |
| Corrections applied to curated order lines | 1,884 | 0 | All usable corrections applied once (MERGE); 347,582.51 GHS of discount added |
| **Products** | 1,200 | 0 | No duplicates, no blanks |
| **Promotions** | 74 | 0 | No overlapping windows, all times parse |

## Findings, ranked by risk

### F-01: November 2025 exported twice — Severity: Critical

- **What it is:** The order export dated 2026-01-05 is a second export of November 2025 (orders from 2025-11-01 to the first hour of 2025-12-01). Every one of its 220,811 lines also appears in the 2025-12-02 export.
- **How I detected it:** `01_profile.py` O1 (25 files for 24 months; two files with the same order-time range and row count) and O2 (duplicate order-line keys); `03_dupes_corrections.py` section 1.
- **Scale:** 220,811 lines, 125,187 orders. 189,799 are identical copies; 31,012 differ only in status. Every status change moves forward (pending → delivered 28,123, → cancelled 1,751, → returned 1,138). No two copies share the same export time.
- **Effect on the client's number:** Adding all files together doubles November 2025, the biggest month of the year, including Black Friday 2025. Comparisons within November partly cancel (both sides double), but total revenue, Black Friday 2025 against 2024, and any promotion whose comparison days reach into November (e.g. FS2512A on 3 December) are distorted. It flatters the results and does not look like an error.
- **What I did about it:** Keep the copy with the latest `exported_at` for each order line (decided 2026-12-15; see the duplicates & corrections ADR). Superseded copies are counted in the reconciliation, not silently dropped.
- **Residual risk:** If a future re-export contained a mistake, "latest wins" would accept it. A status moving backwards would reveal that; none exists today.

### F-02: The app did not record the FS2603A discount — Severity: Critical

- **What it is:** Every app order line in promotion FS2603A (March 2026, 25% off) has a discount of 0. Web and WhatsApp lines in the same promotion correctly show 25%.
- **How I detected it:** `02_crosscheck.py` C2 (discount recorded vs promised, by layout × channel × month: zero-discount promotion lines exist only for app, only in March 2026); confirmed against Finance's list in `03_dupes_corrections.py` sections 2–3.
- **Scale:** 1,884 order lines; 347,582.51 GHS of discount missing (307,125.81 on delivered lines, 10,542.95 cancelled, 29,913.75 returned). Finance's list covers exactly these 1,884 lines, and 1,882 match the promised 25% exactly (the other 2 differ by rounding; −0.13 GHS in total).
- **Effect on the client's number:** Uncorrected, FS2603A's revenue is overstated by up to 347,582.51 GHS, so it looks like the best-performing promotion when it may not be. Silent.
- **What I did about it:** Apply Finance's corrections as a replacement of `discount_ghs` (not an addition), once per order line. Implemented in `work/jobs/apply_corrections.py`, run 2026-12-16: 1,884 lines changed.
- **Residual risk:** The cause in the app is unknown. If another promotion was affected and Finance did not notice, I would see it only as zero-discount promotion lines; the check found none outside FS2603A.

### F-03: February 2026 browsing events delivered twice — Severity: Critical

- **What it is:** One batch of clickstream events was delivered a second time, in different files on different ingest dates.
- **How I detected it:** `01_profile.py` C2/C3 (distinct event IDs fewer than rows); `02_crosscheck.py` B1 (all copies identical; all in February 2026) and G3 (busiest days with no promotion).
- **Scale:** 429,495 events twice, including 20,411 purchase events. They sit on 10–12 February 2026, which show 283,530–290,543 events against about 137,475 on an ordinary day without a promotion.
- **Effect on the client's number:** Only ordinary days are inflated, never a promotion day, so the error does not cancel. FS2602A (19 Feb 2026) gets a baseline that is too high and a lift that is too low; a promotion that worked could be judged a failure. Silent.
- **What I did about it:** Keep one copy per `event_id` (copies are identical, so which one does not matter). Implemented in `work/jobs/apply_corrections.py`, run 2026-12-16: 1,884 lines changed.
- **Residual risk:** If a re-sent batch ever contained *changed* events under the same ID, "keep one" would hide the change. None do today.

### F-04: Event names changed at the platform move — Severity: High

- **What it is:** From 13 July 2025 the new storefront records `view` and `add_to_cart` instead of `page_view` and `cart_add`. `purchase`, `search` and `wishlist` are unchanged.
- **How I detected it:** `01_profile.py` C6 (event type values per layout).
- **Scale:** 54,353,439 `view` and 7,415,279 `add_to_cart` events in the new layout; about 14 of the 24 months.
- **Effect on the client's number:** The analyst's report counts only the old names, so every promotion since the move shows 0 views, 0 cart adds and no view-to-buy rate. Sales lift is not affected. Loud: a column of zeros is likely to be questioned.
- **What I did about it:** Map old and new names to one set of event types (`page_view` → `view`, `cart_add` → `add_to_cart`) in the curated events table. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** Another rename in a future export would repeat this; a check that fails on unknown event types would catch it.

### F-05: Returned and pending orders counted as sales — Severity: High

- **What it is:** The analyst's report excludes only `cancelled` lines, so `returned` and `pending` lines count as sales.
- **How I detected it:** Reading `analyst_promo_report.py`; `01_profile.py` O3 (status values); `04_return_rates.py` (rates by promotion and by day of month).
- **Scale:** After de-duplication, returns run at 3.06% of promotion lines and 3.12% of other lines (3.10% inside promotion windows, 3.11% outside). Pending is a timing effect: lines ordered in a month's last 5 days are 63–67% pending; on all other days 0%. 13 of the 74 promotions fall in a month's last 5 days, including both Black Fridays (17 within the last 7). In November's re-export, pending lines later became delivered (about 90.7%), cancelled (5.6%) and returned (3.7%).
- **Effect on the client's number:** Returns inflate revenue by about 3% but the same on promotion and ordinary days, so they cancel out in lift. Pending makes the 13 month-end promotions look a few percent better than mid-month comparison days, whose cancellations and returns are already recorded.
- **What I did about it:** Only `delivered` lines count as sales; returned, cancelled and pending lines stay in the curated table with their status. Promotions whose window falls in a month's last 5 days are reported with a "contains pending orders" flag rather than an estimate. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** The final status of pending lines outside November is unknown (see Could not verify).

### F-06: Store nearly offline on 12–13 July 2025 — Severity: High

- **What it is:** During the platform switch, both feeds almost stop: the old clickstream ends on 12 July, the new one starts on 13 July.
- **How I detected it:** `01_profile.py` C4 (rows per layout per day, July 2025); `02_crosscheck.py` G1 (events and orders per day).
- **Scale:** 12 July: 258 events, 36 orders. 13 July: 87 events, 0 orders. A normal day has about 120,000 events and 3,300 orders.
- **Effect on the client's number:** Used as ordinary comparison days, these two days pull the baseline down and exaggerate lift. Reach depends on how comparison days are chosen.
- **What I did about it:** 12–13 July 2025 are excluded from comparison days. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** None if excluded.

### F-07: Events arrive up to 7 days late — Severity: Medium

- **What it is:** New-layout clickstream files are organised by the day an event *arrived*, not the day it happened.
- **How I detected it:** `01_profile.py` C5 (days between event date and ingest date).
- **Scale:** Same day 62,906,408; 1 day late 7,927,800; 2–7 days late 1,750,936; never more than 7.
- **Effect on the client's number:** A month processed straight after it ends, or read by arrival date, misses up to a week of its events, so a promotion near a month end shows too few views.
- **What I did about it:** Events are assigned to days by their own event time; the single-month rerun reads files that arrived up to 7 days after the month ends. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** A delay longer than 7 days would be missed.

### F-08: Customer ID format changed — Severity: Medium

- **What it is:** New-layout order exports store customer IDs as text, `C` followed by 7 digits; the clickstream and old orders use plain numbers.
- **How I detected it:** `00_inventory.py` (column type change); `01_profile.py` O5 (value shapes); `02_crosscheck.py` A3 (matching orders to their purchase events).
- **Scale:** 3,715,518 new-layout order lines. Removing the `C` matches the clickstream number for 100% of orders (1,943,332 + 44,139).
- **Effect on the client's number:** Matching orders to browsing by customer silently returns nothing after the move. The current report does not do this match.
- **What I did about it:** One numeric customer ID, with the `C` removed from new-layout orders. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** Low; the rule matched every order.

### F-09: Anonymous visitors: blank before, 0 after — Severity: Medium

- **What it is:** Visitors who are not logged in have an empty customer ID in the old layout and customer ID 0 in the new one.
- **How I detected it:** `01_profile.py` C8 (nulls by column); `02_crosscheck.py` E1 (null vs ≤ 0 per event type; about a third of views in both layouts).
- **Scale:** 11,048,623 old-layout events with no customer; 22,725,749 new-layout events with customer 0. Purchases always have a real customer.
- **Effect on the client's number:** Left as 0, every anonymous visitor since the move becomes one "customer", distorting customer counts and per-customer figures. Sales lift is not affected.
- **What I did about it:** Customer 0 is stored as "no customer" (empty), the same as the old layout. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** None known.

### F-10: Clickstream price unit changed from cedis to pesewas — Severity: Medium

- **What it is:** The old clickstream records price in cedis (`price_ghs`, e.g. 10.50); the new one in pesewas (`price_pesewas`, e.g. 1050).
- **How I detected it:** `00_inventory.py` (column name and type change); `01_profile.py` C7 (after dividing by 100, medians 149.99 and 133.99 GHS, maxima identical).
- **Scale:** 68,044,056 priced events in the new layout.
- **Effect on the client's number:** Any figure that mixes the two is 100× off. The current report takes revenue from orders, which are in cedis in both layouts, so it is not affected today.
- **What I did about it:** One price column in cedis; new-layout prices divided by 100. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** None if converted.

### F-11: Export files do not match calendar months — Severity: Medium

- **What it is:** Order files from 2025-04-02 to 2026-05-02 run to about 00:59 on the 1st of the next month; the others end at 23:59.
- **How I detected it:** `01_profile.py` O1 (order-time range per file); `04_return_rates.py` C (small pending share on the 1st of a month).
- **Scale:** Nothing is lost or duplicated by it; only one hour per month sits in the "wrong" file.
- **Effect on the client's number:** A single-month rerun that selects by file would take an hour of the wrong month and disagree with a full rebuild.
- **What I did about it:** The single-month rerun selects order lines by order time, not by export file. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** None if selected by order time.

### F-12: Five refund corrections match no order — Severity: Medium

- **What it is:** All 5 "customer complaint refund" corrections have 8-digit order IDs; every real order ID has 7.
- **How I detected it:** `01_profile.py` F1 (ID shapes; match against orders); `02_crosscheck.py` D1 (2 of 5 would match if the first digit were dropped, 0 if the last).
- **Scale:** 5 of 1,891 corrections (0.26%).
- **Effect on the client's number:** These refunds cannot be applied. Guessing the ID could refund the wrong order.
- **What I did about it:** Quarantined, counted and reported, not applied. The run stops if more than 1% of corrections cannot be applied for any reason (no matching line, unreadable value, the same line with different values, or a discount above the line's value); today 0.26%. Quarantined rows, with their reason, are listed in the run summary, the reconciliation and `lake.kk.corrections_quarantine`. *[Implemented in `work/jobs/`, run 2026-12-16.]*
- **Residual risk:** The refunds' money is not yet reflected; Finance needs to confirm the correct orders.

### F-13: Two corrections listed twice — Severity: Medium

- **What it is:** Two order lines appear twice in Finance's list with the same value.
- **How I detected it:** `01_profile.py` F1; `03_dupes_corrections.py` section 2.
- **Scale:** 2 lines. Applied by addition they would add 230.00 GHS of discount too much (347,812.51 per row vs 347,582.51 per line).
- **Effect on the client's number:** None if corrections replace the discount; 230.00 GHS if they are added.
- **What I did about it:** Corrections are applied once per order line, as a replacement (see F-02).
- **Residual risk:** None if applied as a replacement.

### F-14: 583 events outside the two-year window — Severity: Low

- **What it is:** Events dated just outside 2024-10-01 .. 2026-09-30.
- **How I detected it:** `01_profile.py` C2; `02_crosscheck.py` G4.
- **Scale:** 113 on 2024-09-30 (old layout); 470 on 2026-10-01 between 00:00 and 00:25 (new layout).
- **Effect on the client's number:** Negligible if excluded.
- **What I did about it:** Excluded and counted in the reconciliation.
- **Residual risk:** None.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Time stamps without a time zone (old) and in UTC (new); promotions in "local" time | Three different clocks | Ghana is on UTC all year with no daylight saving, and each order lands a median of under 1 minute after its purchase event in every month and both layouts (`02` A2) |
| Old and new clickstream overlap in July 2025 | Two layouts in the same month could double-count | No event ID appears in both layouts (`01` C4) |
| Customer IDs `C1234567` in new orders | Looks like a different ID system | It is the clickstream number with a `C` in front: 100% match (`02` A3) |
| Search events have no product and no price | Looks like missing data | A search is not about one product; the blanks are exactly the search events (`01` C8/C9) |
| `app_version` blank for about 45% of new events | Looks like missing data | Blank only for desktop and mobile web, which have no app (`02` E1) |
| FREEGIFT lines at price 0 with a code not in the calendar | Looks like broken prices and an unknown promotion | All 11,637 lines are price 0; all 288 products also sell at a normal price elsewhere: free gifts, not a pricing error (`02` C1). Kept as order lines, labelled as free gifts, not counted as promotion revenue. See also Could not verify. |
| Finance's corrected discounts are 25%, while most promotions are 20% | Looks like Finance used the wrong rate | FS2603A promised 25%; 1,882 of 1,884 match exactly, and web/WhatsApp lines show 25% (`03` section 3) |
| 14 corrections above 10,000 GHS | Looks too large | Each is 25% of a large order line; no correction exceeds its line's value (`02` D1) |
| Promotion days much busier than other days | Could be duplicates | Expected: promotion-start days average 236,015 events against 137,475 (`02` G3) |
| Black Friday promotions last 24 hours with category "ALL" | Every other promotion is 2 hours and one category | Both Black Fridays are store-wide day-long events; no promotions overlap (`01` R1) |
| Promotion buyers might return more | Would make promotions look better than they are | Return rates are the same for promotion and other lines (3.06% vs 3.12%) (`04` A/B) |
| Old clickstream has empty customer IDs | Looks like missing data | Visitors who were not logged in; the same share as the new layout's 0s (`02` E1) |

## Could not verify

- **The final status of "pending" lines outside November 2025.** Only November was exported again. November suggests about 9% of pending lines end up cancelled or returned, but I cannot confirm that for other months.
- **What FREEGIFT is.** The data is consistent with a free-gift offer, but it is not in the promotion calendar; the business should confirm.
- **Whether 12–13 July 2025 was a real outage or lost data.** Both feeds drop together, which suggests the store was offline, but the data cannot prove it.
- **The real orders for the 5 complaint refunds.** 2 would match if their first digit were dropped; only Finance can confirm.
- **Why the app failed to record FS2603A's discount**, and whether it could happen again.
- **Why the February 2026 batch was delivered twice.** The effect is clear; the cause is not in the data.
