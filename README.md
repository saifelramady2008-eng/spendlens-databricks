# SpendLens

Which cloud workloads need a cost review today? This AI-assisted Databricks demo compares a fixed threshold with a historical baseline using PySpark, Spark SQL and Delta Lake.

## Verified experiment

The fixture covers 1,000 workloads on two simulated clouds over 120 days. Daily costs include weekly variation, bounded noise and 200 injected spikes. The evaluation uses only the last 30,000 rows out of 120,000.

| Rule | Spikes detected | False alerts | Misses |
|---|---:|---:|---:|
| Fixed threshold of 14,000 cents | 35 | 818 | 165 |
| Per-workload rolling threshold | 200 | 0 | 0 |

These results reflect a deliberately simple synthetic experiment. The large, isolated spikes are easy to separate from bounded normal variation. The fixed rule is a reference, not an optimized competitor. No real-world accuracy or cost savings are implied.

## Reproduce

Import [SpendLens.py](SpendLens.py) as a Databricks source notebook. Run all cells in a scratch catalog with permission to create schemas. A new schema holds billing, scores and daily tables. Its name is printed for cleanup.

1. Check workload-day uniqueness and remove labels before scoring.
2. Compute mean and sample standard deviation over each workload's previous 28 observations. The current day is excluded. Flag amounts more than three standard deviations above the historical mean.
3. Rejoin labels for evaluation and compare the two rules. The notebook prints true positives, false positives and misses in that order.
4. Review 60 cloud-day summaries ranked by estimated excess spend.

## Scope

Production feeds require currency normalization, credits, missing-day handling and monitoring for changes in normal usage. Flagged spend can represent legitimate growth. A human should investigate before changing capacity.
