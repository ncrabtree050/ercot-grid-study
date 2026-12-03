# Texas Grid Study

We study two questions with ERCOT and weather data. How accurately can we forecast regional demand a day ahead? How well do generation models flag unusual output by fuel?

[Open the project website](https://ncrabtree050.github.io/ercot-grid-study/) | [Open the interactive dashboard](https://ncrabtree050.github.io/ercot-grid-study/dashboard.html) | [Group generation results](docs/group-results/) | [Report](docs/ercot-report.pdf) | [Slides](docs/ercot-presentation.pptx)

In 2025, a 24-hour-ahead model cut the average regional demand error from **706 to 428 MW** against repeating last week. During the statewide peak hour, the North Central estimate still fell about **3,002 MW short**. The dashboard lets you inspect both results, change zones, and explore a renewable supply scenario.

![North Central demand at the Texas system peak](docs/peak-day.png)

## Run the demo

Download the source and open `docs/index.html` in a browser. Pick any date in 2024 or 2025 and one of eight ERCOT weather zones. Switch between regional demand and residual demand, or inspect the hourly values. The history panel covers 2018–2025. The online demo runs on GitHub Pages. GitHub’s source-file viewer does not execute JavaScript.

For a local live demo, install `requests`, run `python grid/serve.py`, then open **http://127.0.0.1:8765/**. This serves only the dashboard folder and fetches the ERCOT feed on your machine. The live panel shows measured system demand, source time, and feed availability. The hosted cache also attempts Odessa weather. The historical explorer replays forecasts. The outlook script can produce a separate forecast file when enough recent observations exist. The hosted job retains up to twelve days of recent load and fetches lagged weather. Run `python grid/outlook.py` to issue an outlook locally. The scoring logic was tested using historical inputs as of a fixed issue time; a current online run is still required.

## Evidence for the course rubric

| Requirement | Implementation | Evidence |
| --- | --- | --- |
| Real data and scale | 2018–2025 hourly load, 2023–2025 wind and solar, eight years of temperature coverage | 561,024 regional demand values; 70,128 hourly keys; [normalized archive](history/hourly.csv.gz) |
| Distributed analytics | Original Spark SQL and MLlib random forests; separate partitioned MLlib solver for day-ahead autoregression | [Historical Spark pipeline](train_holdout.py), [forecast pipeline](grid/forecast.py), [original measured timings](evidence/batch_benchmark.csv) |
| Storage and features | Date-partitioned Delta feature table; UTC target and issue time, region, lagged weather/load and calendar features | [Delta builder and key checks](grid/lake.py); class ZIP includes an eight-version, 559,488-row physical snapshot |
| Continuous batch and serving | Scheduled fetch of actual demand and weather; Delta merge by interval, persisted output, static Pages deployment | [Refresh code](grid/live.py), [Pages workflow](.github/workflows/pages.yml), [dashboard](docs/index.html) |
| Benchmarking | One full Spark run and three repeated local aggregation scales, including 5.02 GiB of logical input | [Raw trial timings](history/benchmark.json), [report](docs/ercot-report.pdf) |
| Communication | Ten-slide talk with presenter notes, written report, visual replay, class demo | [Project plan](PROJECT_PLAN.md) and links above |

## Reproduce the results

Use Python 3.12+ for the expanded pipeline. Python 3.12 is specified in CI for broad wheel support. The archived demo and CSV audit need no new API access.

```sh
python -m pip install -r grid/requirements.txt
python grid/forecast.py
python grid/benchmark.py
python grid/lake.py
python grid/lake.py
python analysis/audit.py
```

The first model command uses four local workers. The Delta tool inserts previously unseen year/zone/target keys and checks uniqueness and row count. Replaying identical input preserves the logical contents. To rebuild from ERCOT workbooks and weather, run `python grid/acquire.py incoming`, add the two supplied 2025 workbooks as `incoming/Native_Load_2025.xlsx` and `incoming/IntGenbyFuel2025.xlsx`, then run `python grid/ingest.py incoming`. The class ZIP contains the historical source workbooks. The compressed archive is sufficient for routine replay.

For Spark, install Java 17 and PySpark, then run:

```sh
python -m pip install pyspark==4.0.1
spark-submit --master "local[2]" grid/forecast.py --engine spark
```

The Spark path distributes feature rows across four partitions and fits a separate MLlib linear regression for each zone and renewable series. Both solver paths consume the same features and frozen chronological split. Published regional metrics come from the executed NumPy least-squares run. The original Spark job was measured. The new Spark path and standard Delta client replay are configured in [the validation workflow](.github/workflows/model.yml); the current local session could not start Spark's loopback gateway. Check the workflow log before claiming a new distributed runtime.

## Reading the results

- The demand test contains 70,272 zone-hours in 2024 and 70,080 in 2025. The latter is a complete calendar year, including daylight-saving transitions.
- Each rolling forecast targets one hour 24 elapsed hours ahead. The latest load input is the interval beginning 25 hours before the target. Prior-week persistence uses 168 elapsed hours.
- Residual demand equals regional load less a fixed allocation of statewide wind and solar. The allocation uses 2023 demand shares. Physical imbalance requires local generation, interchange and matching geographic boundaries. The dashboard explicitly labels the scenario.
- The original anomaly analysis has a separate October–December holdout. Its 22.3% generation MAE reduction and 42.7% anomaly recall apply to same-hour estimation. The earlier seven-day monitoring prototype in `forecast_monitor.py` uses optional ERCOT credentials. Public dashboard and archive replay require none.
- The 5.02 GiB benchmark measures in-memory aggregation over synthetic copies of observed values. It does not represent 5 GiB of distinct historical records or streaming latency.

## Publish

Create the **ercot-grid-study** repository, push the public source on `main`, and select **Settings → Pages → Source → GitHub Actions**. The Pages workflow deploys the contents of `docs/` and requests public observations at minutes 13 and 43 each hour. The public chart also tries a direct request every five minutes while open. If an upstream call fails, the dashboard dates any cached value or shows the unavailable state. GitHub schedules and external feed availability affect freshness.

## Sources and disclosure

[ERCOT hourly load archive](https://www.ercot.com/gridinfo/load/load_hist) · [ERCOT fuel mix](https://www.ercot.com/gridinfo/generation) · [Historical temperature and load mirror](https://github.com/uzzal2200/-Electricity-Load-Forecasting-/tree/e28056115a05c9dee505cdbba836030e66e1ac19/Data) · [Historical fuel workbook mirror](https://github.com/lukektan917/AC209a-Carbon-Intensity/tree/601478b77576b68825f347f1d6a4a980b63cd094/clara/raw) · [Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api) · [ERCOT live demand](https://www.ercot.com/gridmktinfo/dashboards/supplyanddemand)

AI assistance supported retrieval, analysis, implementation, visual design and drafting. The report identifies source changes, the train/test split, the physical limits of regional supply allocation, and the execution evidence behind each claim. The group is responsible for reviewing and presenting the work.

