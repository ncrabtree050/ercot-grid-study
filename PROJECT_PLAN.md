# Final project plan and evidence

The project asks whether a planner gains enough accuracy from regional day-ahead demand models to improve on repeating the same hour from last week. The peak-hour example tests the practical limit of the annual score.

| Course milestone | Work delivered | Verification |
| --- | --- | --- |
| Weeks 1–2: architecture and schema | Sources, UTC hourly grain, regional feature and serving schemas | Unique hourly index, zone/target keys, year partitions |
| Weeks 3–5: ingestion | Eight real load years, two temperature sources and three renewable years; public feed refresher | Annual workbook lengths, operating dates, per-fuel daily energy totals |
| Weeks 6–8: processing | Spark SQL/MLlib historical study, local and Spark variants of regional models | Chronological forecast origins and prior-week baseline; full 2025 retained |
| Weeks 9–10: storage and serving | Physical Delta feature snapshot, incremental merge implementation, monthly chart files | Eight transaction versions, verified Parquet row counts, keyed replay check in CI |
| Weeks 11–12: demo and evaluation | Dashboard, load tests, written report, presentation, GitHub Pages deployment workflow | Two complete replay years, 96 months of demand, measured batch and scale receipts |

These are milestone mappings, not a retrospective claim about the actual week each task occurred. Public deployment and a network-connected verification of the live refresh are independent release checks. The supplied scoring categories total 120% under a 100-mark heading; all listed categories are covered without rescaling points.

