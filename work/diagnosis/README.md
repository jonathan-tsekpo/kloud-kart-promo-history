# Data diagnosis scripts

Read-only checks on the generator's exports, written for deliverable 1
(`data_findings.md`). They never change, move or delete anything under
`/home/jovyan/data`. They print aggregates only (counts, ranges, value shapes),
never order or customer ids.

## Run

From the repository root, with `<copy>` = `dev` (2% sample, for trying scripts out)
or `history` (full two-year export, the evidence):

```powershell
docker compose exec spark python /home/jovyan/work/diagnosis/00_inventory.py <copy>
docker compose exec spark spark-submit /home/jovyan/work/diagnosis/01_profile.py <copy>
docker compose exec spark spark-submit /home/jovyan/work/diagnosis/02_crosscheck.py <copy>
docker compose exec spark spark-submit /home/jovyan/work/diagnosis/03_dupes_corrections.py <copy>
docker compose exec spark spark-submit /home/jovyan/work/diagnosis/04_return_rates.py <copy>
```

Run them in order. Each writes its output to `out/<copy>/<script name>.txt`.

## Files

| File | What it checks |
|---|---|
| `kk_read.py` | Shared readers: one explicit schema per source and layout (old/new platform). |
| `00_inventory.py` | Folders, file counts and sizes, path layout, every distinct Parquet schema, CSV headers. |
| `01_profile.py` | Each source on its own: rows per month, duplicate keys, nulls, value ranges, event names, late arrivals, corrections parsing and matching. |
| `02_crosscheck.py` | Sources against each other: purchase events vs orders (clock and customer id), duplicate events, free-gift lines, promo discounts by channel, corrections by reason, the platform switch-over, busy days vs promotions. |
| `03_dupes_corrections.py` | Evidence for the duplicates & corrections decision: status changes in re-exported lines, corrections vs zero-discount lines, corrected value vs promised discount. |
| `04_return_rates.py` | Are promotion orders returned, cancelled or left pending more often than ordinary orders? By promo code and by promo window; pending by day of month. |

## Output folders

| Folder | Contents | In git |
|---|---|---|
| `out/dev/` | Trial runs on the 2% sample. Figures here are not Kloud Kart's real numbers. | No (git-ignored) |
| `out/history/` | Runs on the full history. The figures `data_findings.md` quotes. | Yes |
