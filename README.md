# Wind Turbine Data Pipeline

A scalable, testable data pipeline that ingests daily wind-turbine telemetry,
cleans it, computes per-turbine summary statistics, flags anomalous output, and
publishes the results for analysis.

It is implemented as a **Databricks Asset Bundle** running a **Lakeflow
Declarative Pipeline** (DLT) over a **medallion (bronze → silver → gold)**
architecture, orchestrated by a scheduled daily job, with a Lakeview dashboard on
top. All transformation logic lives in a plain-PySpark library that runs and is
tested locally with no Databricks runtime required.

![Lakeview dashboard running on Databricks](docs/dashboard_databricks.png)

> The live Lakeview dashboard
> ([`dashboards/turbine_analytics.lvdash.json`](dashboards/turbine_analytics.lvdash.json))
> reading the gold tables: average power by turbine, farm-wide daily trend,
> anomalous readings per turbine, and the per-turbine power range (min–max) and
> mean.

This solution has been **deployed and run end-to-end on Databricks** (Free
Edition). See [Deployed on Databricks](#deployed-on-databricks) below for the
pipeline DAG and ingestion screenshots.

---

## Solution design

### Architecture

```
 daily CSV drops (per group of 5 turbines)
        │   data_group_1.csv  data_group_2.csv  data_group_3.csv
        ▼
┌──────────────────── BRONZE (raw, append-only) ────────────────────┐
│ Auto Loader (cloudFiles) + declared schema + lineage columns       │
│ → bronze_turbine_raw                                               │
└────────────────────────────────────────────────────────────────────┘
        ▼
┌──────────────────── SILVER (clean + DQ) ──────────────────────────┐
│ cast types → de-duplicate → CSV-driven DQ rule engine splits:      │
│   • pass  → silver_turbine_clean      (missing power imputed)      │
│   • fail  → silver_turbine_quarantine (tagged with broken rules)   │
└────────────────────────────────────────────────────────────────────┘
        ▼
┌──────────────────── GOLD (business aggregates) ───────────────────┐
│ gold_turbine_daily_stats   – min / max / avg / stddev per turbine  │
│ gold_turbine_anomalies     – readings outside ±2σ of turbine mean  │
└────────────────────────────────────────────────────────────────────┘
        ▼
   Lakeview dashboard  +  downstream SQL / BI
```

### Why this shape

* **Medallion layers** give a clear contract at each stage: bronze is an
  immutable audit of what arrived, silver is trustworthy cleaned data, gold is
  business-ready. Each layer is independently queryable and debuggable.
* **Auto Loader with a *declared* schema** (`turbine_pipeline.schema.RAW_SCHEMA`)
  ingests new daily files incrementally and idempotently, and fails loudly on
  schema drift instead of silently inferring it away. Because each turbine always
  lands in the same file, Auto Loader scales naturally as more turbine groups /
  files are added — no code change required.
* **DQ rules live in [`conf/dq_rules.csv`](conf/dq_rules.csv), not in code**, so
  analysts can tune validity checks without a redeploy. Failing rows are
  *quarantined* (kept, tagged with the exact rules they broke) rather than
  dropped, so nothing is lost silently and bad data can be investigated.
* **Transformation logic is framework-agnostic.** Everything in
  [`src/turbine_pipeline`](src/turbine_pipeline) operates on plain Spark
  DataFrames, so the same code is unit-tested locally and reused unchanged by the
  thin DLT wrappers in [`src/pipelines`](src/pipelines). This is what keeps the
  pipeline both scalable (runs distributed on Databricks) and testable (runs on a
  laptop).

### How each requirement is met

| Requirement | Where |
|---|---|
| **Clean the data** (missing values & outliers) | Silver. Physically-impossible values are quarantined; missing power readings (sensor drop-outs) are imputed with the turbine/period mean, falling back to the turbine's overall mean. Each imputed value is flagged with `is_imputed`. |
| **Summary statistics** (min/max/avg over 24h) | `gold_turbine_daily_stats` — min, max, avg, plus stddev, reading count and imputed count, per turbine per day. |
| **Identify anomalies** (>2σ from mean) | `gold_turbine_anomalies` — for each turbine and period, readings beyond `mean ± 2·stddev` are returned with their `z_score` and bounds. |
| **Store processed data** | All layers are Delta tables in Unity Catalog (`${catalog}.${schema}`), queryable by SQL/BI and the dashboard. |

### Assumptions

* **Time period = calendar day.** The brief suggests "e.g. 24 hours"; the window
  is configurable in [`config.py`](src/turbine_pipeline/config.py) (`day`/`hour`).
* **Anomaly definition.** "Turbines whose output is outside 2 standard deviations
  from the mean" is interpreted per turbine, per period: each turbine's own
  mean/stddev for the period defines its expected band, and individual readings
  outside that band are flagged. The sigma multiplier is configurable.
* A turbine/period needs **≥ 5 readings** before anomalies are flagged, to avoid
  false positives on days decimated by sensor drop-outs (`min_readings_for_anomaly`).
* **Valid physical ranges** (used as DQ rules): wind speed 0–50 m/s, wind
  direction 0–360°, power output 0–10 MW, turbine id 1–15. Tune in the DQ CSV.
* **Missing vs. invalid:** a *null* reading is treated as a recoverable sensor
  drop-out and imputed; a *present but out-of-range* reading is treated as a
  corrupt sensor value and quarantined.
* Daily files may be re-delivered or overlap, so silver **de-duplicates** on
  `(turbine_id, timestamp)`, keeping the most recently ingested row.
* The supplied sample (March 2022, 15 turbines, hourly) is pristine. The cleaning
  paths are exercised by the integration tests, which inject a missing value and
  an outlier and assert they are imputed and quarantined respectively.

---

## Repository structure

```
.
├── databricks.yml                 # Asset Bundle: vars + dev/prod targets
├── resources/
│   ├── turbine_pipeline.yml        # Declarative (DLT) pipeline definition
│   └── turbine_job.yml             # Daily scheduled orchestration job
├── conf/
│   └── dq_rules.csv                # Data-quality rules (editable by analysts)
├── src/
│   ├── turbine_pipeline/           # Framework-agnostic, unit-tested library
│   │   ├── schema.py               #   declared raw/typed schemas
│   │   ├── config.py               #   tunable parameters
│   │   ├── dq.py                   #   CSV-driven DQ rule engine
│   │   ├── transforms.py           #   cast/dedup/impute/stats/anomalies
│   │   └── pipeline.py             #   pure end-to-end composition
│   ├── bronze.py                   # Thin DLT wrapper: Auto Loader ingestion
│   ├── silver.py                   # Thin DLT wrapper: clean + quarantine
│   └── gold.py                     # Thin DLT wrapper: stats + anomalies
├── dashboards/
│   └── turbine_analytics.lvdash.json
├── scripts/
│   └── run_local.py                # run the whole pipeline on the sample CSVs
├── tests/
│   ├── conftest.py                 # shared local SparkSession fixture
│   ├── unit/                       # fast, isolated transform tests
│   └── integration/                # end-to-end raw→gold tests over sample data
├── .github/workflows/ci.yml        # lint + unit + integration + bundle validate + deploy
├── data/                           # provided sample CSVs (one per turbine group)
└── docs/                           # dashboard + deployment screenshots
```

> The DLT entry files (`src/bronze.py`, `src/silver.py`, `src/gold.py`) sit
> beside the `turbine_pipeline` package so they can import it directly when run as
> workspace files in the pipeline.

---

## Running locally

Requires Python 3.10+ and Java 8/11/17 (for PySpark).

```bash
pip install -r requirements-dev.txt

# Run the full bronze→silver→gold pipeline on the sample CSVs.
# Prints gold stats + anomalies and writes Parquet to output/.
python scripts/run_local.py
```

## Testing

Unit and integration tests are separated so failures are easy to localise.

```bash
pytest                      # everything
pytest tests/unit -m unit           # fast transform-level tests
pytest tests/integration -m integration   # end-to-end raw→gold tests
```

* **Unit tests** ([`tests/unit`](tests/unit)) cover each transform and the DQ
  engine in isolation with tiny in-memory DataFrames — type casting, dedup,
  imputation (incl. flagging), summary stats, anomaly detection (incl. the
  sparse-period guard), and rule routing.
* **Integration tests** ([`tests/integration`](tests/integration)) read a real
  CSV through the full pipeline and assert that clean data flows to gold, an
  injected outlier is quarantined, an injected missing value is imputed, and a
  known spike is flagged as an anomaly.

## Deploying to Databricks

The project is a [Databricks Asset Bundle](https://docs.databricks.com/dev-tools/bundles/).
Set your workspace `host` (and a SQL `warehouse_id` for the dashboard) in
[`databricks.yml`](databricks.yml), then:

```bash
databricks bundle validate -t dev      # validate config
databricks bundle deploy   -t dev      # deploy pipeline + job
databricks bundle run turbine_daily_job -t dev   # trigger a run on demand
```

* `dev` deploys in development mode (schedule **paused**, isolated resources).
* `prod` deploys with the daily schedule **active** (06:00 UTC) and managed
  permissions. CI deploys `prod` automatically on merge to `main`.
* The Lakeview dashboard is defined in
  [`dashboards/turbine_analytics.lvdash.json`](dashboards/turbine_analytics.lvdash.json)
  and published against a SQL warehouse via the Lakeview API
  (`POST /api/2.0/lakeview/dashboards`). It can also be added as a bundle
  `dashboards:` resource on Databricks CLI ≥ 0.232.

Point the pipeline at your landing location by overriding the `source_path`
variable (default `/Volumes/workspace/turbine/landing`); drop the daily CSVs there
and Auto Loader picks them up incrementally.

## Deployed on Databricks

The bundle was deployed and run end-to-end on Databricks Free Edition. The daily
CSVs land in a Unity Catalog volume that Auto Loader watches:

![Landing volume in Catalog Explorer](docs/catalog_volume.png)

A single scheduled job refreshes the Declarative Pipeline, materialising the
bronze → silver → gold medallion graph. The run below shows the record counts at
each stage — 11K clean silver rows, 0 quarantined (the sample is clean), 465
daily-stat rows and 75 anomalies — matching the local test results exactly:

![Pipeline run DAG](docs/pipeline_run.png)

> Note: on Free Edition the pipeline runs **serverless** (required) and the
> Lakeview dashboard is bound to the serverless SQL warehouse.

## CI/CD

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every PR: lint
(ruff) → unit tests → integration tests → `databricks bundle validate`. On merge
to `main` it additionally deploys the bundle to the `prod` target.
