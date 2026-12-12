# CareSync Health Network - Databricks Repository

> Part of **CareSync Health Network - Metadata-Driven Data Platform on Azure & Databricks**.
> This is the **Databricks repo** (transformation layer). The companion **Azure Data Factory repo** holds ingestion and orchestration.

CareSync is an end-to-end, metadata-driven data engineering project for a multi-hospital healthcare network. It ingests relational data from an internal hospital system (PostgreSQL) and recurring file-based feeds from external partners (CSV). A single reusable Azure Data Factory (ADF) pipeline, configured entirely from a SQL control table, lands the data and calls the notebooks in this repo. Every run is audited and reported by email.

This repo transforms the landed data with **PySpark and Delta Lake** through a **Bronze - Silver - Gold medallion architecture** governed by **Unity Catalog**. The Gold tables serve Databricks AI/BI Dashboards, a Genie Agent and Genie ONE.

### Role of this repo in the platform

| Concern | Owned by | Where |
| --- | --- | --- |
| Source extraction (Postgres, partner CSV), watermarks, control table | Azure Data Factory + Azure SQL Database | ADF repo / `ctrl` schema |
| Landing files in ADLS Gen2 | Azure Data Factory | `landing` volume |
| Landing -> Bronze -> Silver, calendar, Gold | **Databricks (this repo)** | Notebooks below |
| Audit logging and email alerts | ADF + Azure Logic Apps (using the record counts returned by these notebooks) | `ctrl.audit_log` |
| Governance | Unity Catalog, managed identities, Azure Key Vault | Catalog `caresync_adb` |
| Consumption | Databricks AI/BI Dashboard, Genie Agent, Genie ONE | Gold schema |

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Key Features](#key-features)
3. [Repository Structure](#repository-structure)
4. [Unity Catalog Layout](#unity-catalog-layout)
5. [Source Systems & Landing Zone](#source-systems--landing-zone)
6. [Layer 1 - Landing to Bronze](#layer-1---landing-to-bronze)
7. [Layer 2 - Bronze to Silver](#layer-2---bronze-to-silver)
8. [Calendar Dimension](#calendar-dimension)
9. [Layer 3 - Silver to Gold](#layer-3---silver-to-gold)
10. [Data Quality & Validation](#data-quality--validation)
11. [Consumption - Dashboard, Genie Agent, Genie ONE](#consumption---dashboard-genie-agent-genie-one)
12. [How to Run](#how-to-run)
13. [Integration Contract with Azure Data Factory](#integration-contract-with-azure-data-factory)
14. [Governance & Security](#governance--security)
15. [CI/CD](#cicd)
16. [Conventions & Best Practices](#conventions--best-practices)
17. [Known Notes & Caveats](#known-notes--caveats)
18. [Tech Stack](#tech-stack)

---

## Architecture Overview

```
  SOURCES             INGESTION (ADF repo)            TRANSFORMATION (this repo, Databricks)                          CONSUMPTION
 +--------------+    +----------------------+    +---------+    +---------+    +---------+    +-----------------------+    +---------------------+
 | PostgreSQL   |    | ADF metadata-driven  |    | Landing |    | Bronze  |    | Silver  |    | Gold                  |    | AI/BI Dashboard     |
 | (hospitals,  |--->| pipeline             |--->| (UC     |--->| (raw,   |--->| (clean, |--->| patient_360           |--->| Genie Agent         |
 |  doctors,    |    | Lookup ctrl config   |    |  volume |    |  append |    |  FULL / |    | hospital_daily_summary|    | Genie ONE           |
 |  patients)   |    | -> ForEach -> Copy   |    |  on     |    |  + audit|    |  APPEND/|    | lab_test_trends       |    +---------------------+
 | Partner CSV  |--->| -> Databricks NB     |    |  ADLS)  |    |  cols)  |    |  MERGE) |    +-----------------------+
 | (insurance,  |    | -> audit + email     |    +---------+    +---------+    +---------+               ^
 |  lab_results)|    +----------------------+                                         ^              silver.calendar
 +--------------+              |                                                      |
                               v                                        prepare_calendar_table
          Azure SQL DB (ctrl.table_config, ctrl.watermark, ctrl.audit_log)
          Azure Logic Apps (status email)  |  Azure Key Vault (secrets)

  Wrapped around the pipeline: Unity Catalog (governance) | Managed identities (credential-less access) | GitHub (CI/CD for both repos)
```

| Layer | Purpose | Write pattern | Notebook(s) |
| --- | --- | --- | --- |
| Landing | Raw files exactly as extracted, one folder per load timestamp | Written by ADF Copy activity | n/a (ADF repo) |
| Bronze | Raw history of every load, plus audit columns | Append | `landing_to_bronze` |
| Silver | Cleansed, current-state, deduplicated entities | FULL / APPEND / MERGE (by parameter) | `bronze_to_silver`, `prepare_calendar_table` |
| Gold | Business-level reporting tables | Full rebuild (CREATE OR REPLACE TABLE AS SELECT) | `gold/patient_360`, `gold/hospital_daily_summary`, `gold/lab_test_trends` |

---

## Key Features

* **Generic, metadata-driven notebooks:** `landing_to_bronze` and `bronze_to_silver` serve every table. ADF passes the table name, source system, file format, load type and merge keys from `ctrl.table_config`, so onboarding a new source needs no new notebook.
* **Full and incremental loads:** `FULL` (overwrite), `APPEND` and `MERGE` (upsert on business keys). ADF pulls incremental extracts with a watermark, and `MERGE` applies them to Silver.
* **Medallion architecture on Delta Lake:** raw (Bronze), standardized (Silver) and curated reporting (Gold) layers, plus a calendar dimension.
* **Spec-driven Gold layer:** the three Gold notebooks are built from a Source-to-Target Mapping (STTM) workbook.
* **Built-in data checks:** every notebook validates its output, and each one returns a record count to ADF for audit logging.
* **Governed access:** Unity Catalog with storage credentials and managed identities. No account keys or passwords in code.
* **Several ways to consume the data:** a multi-page AI/BI dashboard, a scoped Genie Agent and workspace-wide Genie ONE, all on the same Gold tables.

---

## Repository Structure

In the overall project this repo appears as `05_Databricks_Repository/`.

```
caresync_adb/
|-- README.md                          <- this file
|-- landing_to_bronze                  <- generic, parameterised Landing -> Bronze loader
|-- bronze_to_silver                   <- generic, parameterised Bronze -> Silver loader (FULL / APPEND / MERGE)
|-- prepare_calendar_table             <- builds the silver.calendar date dimension
`-- gold/
    |-- sttm_silver_to_gold.xlsx       <- Source-to-Target Mapping (STTM) spec for the gold layer
    |-- patient_360                    <- builds gold.patient_360
    |-- hospital_daily_summary         <- builds gold.hospital_daily_summary
    `-- lab_test_trends                <- builds gold.lab_test_trends
```

---

## Unity Catalog Layout

All objects are in the **`caresync_adb`** catalog.

| Schema | Object | Type | Description |
| --- | --- | --- | --- |
| `landing` | `landing_volume` | Volume | Raw source file drop zone |
| `bronze` | `doctors`, `hospitals`, `insurance_providers`, `lab_results`, `patients` | Managed Delta tables | Raw append-only history of every landing load |
| `silver` | `doctors`, `hospitals`, `insurance_providers`, `lab_results`, `patients` | Managed Delta tables | Cleansed, deduplicated entities |
| `silver` | `calendar` | Managed Delta table | Date dimension, 1940-01-01 to 2030-12-31 |
| `gold` | `patient_360` | Managed Delta table | One row per patient |
| `gold` | `hospital_daily_summary` | Managed Delta table | One row per hospital per day |
| `gold` | `lab_test_trends` | Managed Delta table | One row per test type per month |

### Entity overview (Silver)

| Table | Grain | Key |
| --- | --- | --- |
| `silver.patients` | One row per patient | `patient_id` |
| `silver.hospitals` | One row per hospital | `hospital_id` |
| `silver.doctors` | One row per doctor | `doctor_id` |
| `silver.insurance_providers` | One row per insurance provider | `insurance_provider_id` |
| `silver.lab_results` | One row per lab test | `lab_result_id` |
| `silver.calendar` | One row per calendar day | `date_key` (yyyyMMdd int) |

**Key relationships**

* `patients.registered_hospital_id` -> `hospitals.hospital_id`
* `patients.insurance_provider_id` -> `insurance_providers.insurance_provider_id`
* `lab_results.patient_id` -> `patients.patient_id`
* `lab_results.hospital_id` -> `hospitals.hospital_id`
* `lab_results.doctor_id` -> `doctors.doctor_id`
* `CAST(DATE_FORMAT(<date>, 'yyyyMMdd') AS INT)` -> `calendar.date_key`

---

## Source Systems & Landing Zone

Source data is extracted by the **ADF repo's** metadata-driven pipeline and written to ADLS Gen2. Databricks reads it through the Unity Catalog landing volume:

```
/Volumes/caresync_adb/landing/landing_volume/<source_system>/<table_name>/<landing_timestamp>/
```

| Source system folder | Tables | File format |
| --- | --- | --- |
| `neon_postgres` | `doctors`, `hospitals`, `patients` | Parquet |
| `adls_csv` | `insurance_providers`, `lab_results` | CSV (with header) |

`landing_timestamp` is the load-batch folder name, formatted as `yyyy-MM-dd_HH:mm:ss` (for example `2026-12-04_01:10:03`). It identifies a batch end to end through Bronze and Silver.

---

## Layer 1 - Landing to Bronze

**Notebook:** `landing_to_bronze`

A generic, parameter-driven notebook that loads **one table and one batch** per run.

| Parameter | Example | Description |
| --- | --- | --- |
| `source_system` | `neon_postgres` | Landing sub-folder of the source system |
| `table_name` | `patients` | Entity / target table name |
| `landing_timestamp` | `2026-12-04_01:10:03` | Batch folder to load |
| `source_file_format` | `parquet` or `csv` | `csv` reads with header + inferSchema; anything else reads as Parquet |

**Logic**

1. Build the path `/Volumes/caresync_adb/landing/landing_volume/{source_system}/{table_name}/{landing_timestamp}/`.
2. If the path is missing or empty, **exit gracefully** with `dbutils.notebook.exit(...)` so the orchestrator does not fail.
3. Read the files (CSV or Parquet).
4. Add audit columns:
   * `landing_timestamp` - the batch identifier (literal)
   * `insert_timestamp` - `current_timestamp()`
5. **Append** to `caresync_adb.bronze.{table_name}`.

Bronze keeps every batch ever loaded, so it holds the full history (and duplicates across batches).

---

## Layer 2 - Bronze to Silver

**Notebook:** `bronze_to_silver`

A generic, parameter-driven notebook that promotes **one batch** of one table from Bronze to Silver.

| Parameter | Example | Description |
| --- | --- | --- |
| `landing_timestamp` | `2026-12-04_01:10:03` | Bronze batch to process (filters `bronze.{table}.landing_timestamp`) |
| `table_name` | `patients` | Entity / target table name |
| `load_type` | `FULL` / `APPEND` / `MERGE` | Write strategy (case-insensitive) |
| `merge_keys` | `patient_id` | Comma-separated business keys; required for `MERGE` |

**Logic**

1. Read `caresync_adb.bronze.{table_name}` filtered to the given `landing_timestamp`.
2. Set `insert_timestamp` and `update_timestamp` to `current_timestamp()`.
3. Write to `caresync_adb.silver.{table_name}` based on `load_type`:

| load_type | Behaviour |
| --- | --- |
| `FULL` | Overwrite the Silver table with the batch |
| `APPEND` | Append the batch (creates the table if missing) |
| `MERGE` | Upsert on `merge_keys` with Delta `MERGE`. The first run creates the table. Source rows are deduplicated on the keys first. On update, the original `insert_timestamp` is kept and all other columns are refreshed. Unmatched rows are inserted. |

4. Validation: raises an error if `merge_keys` is missing or not in the data, or if `load_type` is not supported.
5. Returns the processed record count through `dbutils.notebook.exit(str(count))`, which the orchestrator can use for logging.

---

## Calendar Dimension

**Notebook:** `prepare_calendar_table` -> `caresync_adb.silver.calendar`

A standard date dimension with one row per day from **1940-01-01 to 2030-12-31** (33,238 rows). The range covers patient dates of birth as well as test dates. The table is overwritten (`overwriteSchema=true`) each time it runs, and it only needs to run once or whenever the range changes.

| Column group | Columns |
| --- | --- |
| Keys | `date_key` (int yyyyMMdd), `date` |
| Day | `day`, `day_name`, `day_name_short`, `day_of_week` (1=Sun), `iso_day_of_week` (1=Mon), `day_of_year` |
| Week / Month | `week_of_year`, `month`, `month_name`, `month_name_short`, `days_in_month` |
| Quarter / Year | `quarter`, `quarter_name` (Q1..Q4), `year`, `year_month`, `year_quarter` |
| Boundaries | `first_day_of_month`, `last_day_of_month`, `first_day_of_quarter`, `last_day_of_quarter`, `first_day_of_year`, `last_day_of_year` |
| Flags | `is_weekend`, `is_weekday`, `is_month_start`, `is_month_end`, `is_leap_year` |

The notebook validates its output: row count = distinct `date_key` = expected day count.

---

## Layer 3 - Silver to Gold

The Gold layer is specified in **`gold/sttm_silver_to_gold.xlsx`** (Source-to-Target Mapping). It has these sheets:

* **Overview & Conventions** - naming, placeholders, load strategy, join policy, source tables
* **patient_360**, **hospital_daily_summary**, **lab_test_trends** - grain, sources, joins, filters and column-level rules for each table

**STTM conventions applied in every gold notebook**

* Load strategy: **full rebuild every run** with `CREATE OR REPLACE TABLE ... AS SELECT` (no incremental merge).
* Join policy: **LEFT JOIN from the driving table**, so rows are never dropped when child data is missing.
* Catalog is a parameter (widget `catalog`, default `caresync_adb`). It is checked against `[A-Za-z0-9_]+` to prevent SQL injection.
* Each notebook validates its grain and row counts with assertions and returns the gold row count through `dbutils.notebook.exit`.

### gold.patient_360

**Notebook:** `gold/patient_360` | **Grain:** one row per patient

* Driving table: `silver.patients`
* LEFT JOIN `silver.hospitals` (hospital name), `silver.insurance_providers` (provider name, deduplicated to one row per `insurance_provider_id` using the latest `update_timestamp`), and aggregated `silver.lab_results`
* Columns: `patient_id`, `first_name`, `last_name`, `date_of_birth`, `age` (from DOB, /365.25), `gender`, `city`, `state`, `hospital_id`, `hospital_name`, `insurance_provider_id`, `insurance_provider_name`, `total_tests`, `abnormal_test_count`, `critical_test_count`, `last_test_date`
* Patients with no tests get 0 counts and a null `last_test_date`.

### gold.hospital_daily_summary

**Notebook:** `gold/hospital_daily_summary` | **Grain:** one row per hospital per test date

* Driving table: `silver.lab_results` aggregated by `hospital_id`, `test_date`
* LEFT JOIN `silver.hospitals` (name) and `silver.calendar` (`day_name`, `is_weekend`)
* Metrics: `total_tests`, `unique_patients_tested`, `active_doctor_count`, `abnormal_test_count`, `critical_test_count`, `abnormal_rate_pct`, `critical_rate_pct`
* Trend: `prev_day_total_tests` (LAG over the hospital's previous active day) and `test_volume_change_pct` (null when there is no previous day or it is 0)

### gold.lab_test_trends

**Notebook:** `gold/lab_test_trends` | **Grain:** one row per test name per calendar month

* Driving table: `silver.lab_results` aggregated by `test_name`, year, month
* LEFT JOIN `silver.calendar` on the first day of the month (`month_name`, `quarter_name`)
* Metrics: `total_tests`, `abnormal_test_count`, `critical_test_count`, `abnormal_rate_pct`, `critical_rate_pct`
* Trend: `prev_month_abnormal_rate_pct` (LAG) and `abnormal_rate_change_pct` (difference in percentage points)

**Result status values** used in the metrics: `result_status = 'Abnormal'` and `result_status = 'Critical'`.

---

## Data Quality & Validation

| Notebook | Checks |
| --- | --- |
| `landing_to_bronze` | Exits gracefully if the landing path is missing or empty |
| `bronze_to_silver` | Validates `load_type`. For MERGE, checks that `merge_keys` are present and exist in the data, and deduplicates source rows on the keys |
| `prepare_calendar_table` | Row count = distinct keys = expected days, plus a weekend-day count |
| `gold/patient_360` | Gold rows = `silver.patients` rows. `patient_id` unique. Sum of `total_tests` = `silver.lab_results` rows |
| `gold/hospital_daily_summary` | Gold rows = distinct (hospital, date). Keys unique. Sum of tests = `silver.lab_results` rows. Missing-calendar check |
| `gold/lab_test_trends` | Gold rows = distinct (test, year, month). Keys unique. Sum of tests = `silver.lab_results` rows. Missing-calendar check |

Reconciliation rule: all three gold tables must add up to the same total test count as `silver.lab_results`.

---

## Consumption - Dashboard, Genie Agent, Genie ONE

All consumption surfaces are built on the same three Gold tables (`patient_360`, `hospital_daily_summary`, `lab_test_trends`):

| Surface | Audience | Description |
| --- | --- | --- |
| **CareSync Clinical Insights** AI/BI dashboard | Clinical and operations leads | Multi-page dashboard (`/Users/manjalyjithin@gmail.com/CareSync Clinical Insights.lvdash.json`) |
| **Genie Agent** | Analysts | Natural-language Q&A scoped to the CareSync Gold tables |
| **Genie ONE** | Business users | Workspace-wide natural-language chat over the governed Gold data |

**Metric guidance:** to roll up rates across hospitals, days or months, compute `SUM(abnormal_test_count) / SUM(total_tests)`. Do not average the `*_rate_pct` columns.

---

## How to Run

### Execution order

```
1. prepare_calendar_table                  (one-time / when the date range changes)
2. landing_to_bronze      x each table      (per new landing batch)
3. bronze_to_silver       x each table      (same landing_timestamp as step 2)
4. gold/patient_360                          \
   gold/hospital_daily_summary                > can run in parallel after silver is loaded
   gold/lab_test_trends                      /
5. Refresh the CareSync Clinical Insights dashboard
```

### Example parameters

| Table | source_system | source_file_format | load_type | merge_keys |
| --- | --- | --- | --- | --- |
| hospitals | `neon_postgres` | `parquet` | `MERGE` | `hospital_id` |
| doctors | `neon_postgres` | `parquet` | `MERGE` | `doctor_id` |
| patients | `neon_postgres` | `parquet` | `MERGE` | `patient_id` |
| insurance_providers | `adls_csv` | `csv` | `MERGE` | `insurance_provider_id` |
| lab_results | `adls_csv` | `csv` | `MERGE` or `APPEND` | `lab_result_id` |

> In production these values come from `ctrl.table_config` in Azure SQL Database (see the ADF repo). The table above is illustrative.

### Orchestration

In production, the **ADF metadata-driven pipeline** runs these notebooks through Databricks Notebook activities, once per row in `ctrl.table_config`. The Gold notebooks run after all tables are loaded into Silver.

### Running manually

1. Open the notebook in the Databricks workspace and attach serverless or a cluster with Unity Catalog access.
2. Fill in the widgets at the top of the notebook.
3. Click **Run all**.

---

## Integration Contract with Azure Data Factory

ADF passes the notebook parameters below as Databricks Notebook activity `baseParameters`. It reads each notebook's return value from `runOutput` and writes it to `ctrl.audit_log`.

| Notebook | Parameters supplied by ADF | Return value (`dbutils.notebook.exit`) |
| --- | --- | --- |
| `landing_to_bronze` | `source_system`, `table_name`, `landing_timestamp`, `source_file_format` | Message `No files found...` / `Path does not exist.` when there is nothing to load; otherwise the notebook completes normally |
| `bronze_to_silver` | `landing_timestamp`, `table_name`, `load_type`, `merge_keys` | Number of records processed |
| `gold/patient_360`, `gold/hospital_daily_summary`, `gold/lab_test_trends` | `catalog` (default `caresync_adb`) | Gold table row count |
| `prepare_calendar_table` | none | none (one-time setup) |

**Contract rules**

* `landing_timestamp` must exactly match the landing folder name that ADF wrote (`yyyy-MM-dd_HH:mm:ss`). The same value must be passed to both `landing_to_bronze` and `bronze_to_silver`.
* `table_name` must match both the landing folder name and the Bronze/Silver table name.
* A failed assertion or `ValueError` fails the notebook activity. ADF then logs the failure and sends the failure email.

---

## Governance & Security

* **Unity Catalog:** all data is in the `caresync_adb` catalog (`landing`, `bronze`, `silver`, `gold` schemas), with UC permissions on schemas and tables.
* **Credential-less storage access:** the ADLS Gen2 landing zone is reached through a Unity Catalog storage credential (Azure managed identity) and the landing volume. There are no account keys in notebooks.
* **Secrets:** source-system credentials are kept in Azure Key Vault and used only by ADF. This repo needs no secrets.
* **Safe SQL:** Gold notebooks validate the `catalog` parameter against `[A-Za-z0-9_]+` before building SQL.

---

## CI/CD

* This repo is a Databricks Git folder (Repos) linked to **GitHub**.
* Workflow: create a feature branch, develop and test the notebooks, open a pull request, review, then merge to `main`.
* ADF Notebook activities point to the notebook paths in this repo, so merged changes are picked up on the next pipeline run.

---

## Conventions & Best Practices

* **Naming:** `<catalog>.<layer>.<entity>`; layers are `landing`, `bronze`, `silver`, `gold`.
* **Audit columns:** Bronze has `landing_timestamp` and `insert_timestamp`. Silver has `landing_timestamp`, `insert_timestamp` and `update_timestamp`.
* **Idempotency:** Gold is a full rebuild, so it is safe to re-run. Silver MERGE is idempotent per batch. Bronze is append-only, so re-running the same batch adds duplicate rows to Bronze (Silver MERGE absorbs them).
* **Security:** gold notebooks validate the catalog identifier before using it in SQL.
* **Spec-driven gold:** any change to gold logic must be reflected in `gold/sttm_silver_to_gold.xlsx` first.
* **Version control:** all changes go through feature branches and pull requests on GitHub (see [CI/CD](#cicd)).

---

## Known Notes & Caveats

* Bronze contains multiple batches per table (history), so Bronze row counts are higher than Silver.
* `silver.insurance_providers` can contain duplicate rows per `insurance_provider_id`. `gold.patient_360` deduplicates it before joining so the patient grain is not inflated.
* Lab result `test_date` spans 2025-01-01 to 2026-09-13. Data is dense from roughly Jan 2025 to Jan 2026 and sparse afterwards. Keep this in mind when you read trends.
* `hospital_daily_summary` only has rows for days with at least one test. The day-over-day change compares to the previous **active** day, not always the previous calendar day.
* The `age` column in `patient_360` uses `CURRENT_DATE()`, so it changes over time with each rebuild.

---

## Tech Stack

Databricks | PySpark | Delta Lake | Unity Catalog | Databricks AI/BI Dashboards | Genie | Azure Data Lake Storage Gen2 | Azure Data Factory (orchestration, companion repo) | GitHub

