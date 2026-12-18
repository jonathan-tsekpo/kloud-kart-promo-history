"""
Compare the DuckDB alternative's promotion table with the Spark pipeline's
lake.kk.promo_performance, promotion by promotion, metric by metric. Read-only.

    docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_promo.py --copy history

A fast answer only counts if it is the same answer.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_common as K  # noqa: E402
import pandas as pd  # noqa: E402

METRICS = [
    "baseline_days_used",
    "promo_orders",
    "base_avg_orders",
    "promo_units",
    "promo_revenue_ghs",
    "base_avg_revenue_ghs",
    "promo_discount_ghs",
    "promo_views",
    "base_avg_views",
    "promo_add_to_cart",
    "promo_purchase_events",
    "lift_orders",
    "lift_revenue_ghs",
    "lift_views",
]
TOL = 0.01  # 1 pesewa / rounding of averages and lifts


def main(spark, args, log):
    path = f"/home/jovyan/work/baseline/duckdb_promo_{args.copy}.csv"
    if not os.path.exists(path):
        raise K.PipelineStop(f"{path} not found: run the DuckDB job on '{args.copy}' first.")
    d = pd.read_csv(path).set_index("promo_code")
    s = spark.table(K.T_PROMO_PERF).select("promo_code", *METRICS).toPandas().set_index("promo_code")
    print(f"\nSpark rows: {len(s)}, DuckDB rows: {len(d)}")
    only = sorted(set(s.index) ^ set(d.index))
    if only:
        print("Promotions in only one of them:", only)
    both = s.index.intersection(d.index)
    bad = []
    for m in METRICS:
        a = pd.to_numeric(s.loc[both, m], errors="coerce").astype(float)
        b = pd.to_numeric(d.loc[both, m], errors="coerce").astype(float)
        diff = (a - b).abs()
        same_null = a.isna() & b.isna()
        # within one pesewa INCLUDING exactly 0.01 (a half-pesewa average rounds differently per tool);
        # the 1e-9 absorbs floating-point noise in the subtraction itself
        mism = both[~same_null & ((diff > TOL + 1e-9) | (a.isna() != b.isna()))]
        print(
            f"  {m:<24} max difference {diff.max(skipna=True):>12.4f}   promotions that differ: {len(mism)}"
        )
        if len(mism):
            bad.append(m)
            for code in list(mism)[:5]:
                print(f"      {code}: spark={a[code]}  duckdb={b[code]}")
    log.step("compared", promotions=len(both), metrics=len(METRICS), metrics_differing=bad)
    print(
        "\nRESULT:",
        "SAME (every figure within 0.01)" if not bad and not only else f"DIFFERENT in {bad or only}",
    )


if __name__ == "__main__":
    K.run_job("compare_promo", main)
