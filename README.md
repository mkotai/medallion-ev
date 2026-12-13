# medallion-ev

Medallion pipeline (Bronze / Silver / Gold) on Snowflake for the Washington
State **Electric Vehicle Population** dataset (Socrata JSON export), built with
Cortex Code in Snowsight for the Snowflake SI Partner Solutions Engineer panel.

> Status: Bronze, Silver (incremental, Iceberg on GCS) and Gold (dbt, incremental
> Dynamic Tables) complete. Orchestration, sharing, semantic model and apps are
> in progress. Full architecture documentation (diagram, alternatives, CI/CD)
> will be added in `docs/`. Pending decision: DEV/PROD separation (evaluated at
> the end).

## Architecture at a glance

| Layer     | Objects                                                                       | Format                                | Refresh                                 |
| --------- | ----------------------------------------------------------------------------- | ------------------------------------- | --------------------------------------- |
| Landing   | `RAW.EV_LANDING` (internal stage)                                             | JSON files                            | —                                       |
| Bronze    | `BRONZE.EV_SOURCE_FILES`, `BRONZE.EV_SOURCE_ROWS`, `BRONZE.SP_INGEST_SOCRATA` | Native                                | Snowpark procedure, idempotent per file |
| Silver    | `SILVER.EV_VEHICLE`, `SILVER.EV_VEHICLE_UTILITY`                              | Iceberg on GCS (`EV_GCS_ICEBERG_VOL`) | Dynamic Table, `INCREMENTAL`            |
| Silver DQ | `SILVER.EV_QUARANTINE`, `GOVERNANCE.DQ_RULES`                                 | Native                                | Dynamic Table, `INCREMENTAL`            |
| Gold      | `DIM_MODEL`, `DIM_GEOGRAPHY`, `DIM_UTILITY`, `DIM_SNAPSHOT`, `FACT_EV_REGISTRATION`, `BRIDGE_REGISTRATION_UTILITY`, `FACT_AGG_MODEL_CITY` + views | Native | dbt → Dynamic Table, `INCREMENTAL` |

Key decisions (details and trade-offs in `docs/cortex_code_journey/`):

- Socrata positional JSON is parsed at **ingestion** (Snowpark) so Silver is
  plain SQL with **incremental** refresh: each monthly file only processes its
  own rows.
- **Silver in Apache Iceberg** for external engines; **Gold native** for
  Fail-safe and Snowflake-internal consumption (Semantic View, Agent,
  Streamlit, Data Sharing).
- Silver keeps **all monthly snapshots**: key `(dol_vehicle_id, snapshot_date)`.

## Repository layout

```
Source/                      source files (EV JSON export, ISO 3780 WMI ranges)
sql/                         deployment scripts, run in numeric order
snowpark/ingest_socrata.py   Snowpark ingestion handler (source of truth)
dbt_ev/                      dbt project for Gold (models, tests, macros)
tests/                       SQL tests, fixtures and repo checks
docs/cortex_code_journey/    daily log: prompts, decisions, trade-offs
```

## How to run

Prerequisites:

1. Snowflake account (Enterprise or higher) with the `COMPUTE_WH` warehouse.
2. GCS bucket `ev-demo-iceberg` (region `us-west1`, Standard class, uniform
   access, versioning on) and a custom IAM role with `storage.buckets.get` and
   `storage.objects.{create,delete,get,list}` granted on the bucket to the
   Snowflake service account shown by `DESC EXTERNAL VOLUME`.
3. This repository opened as a Git workspace named `medallion-ev` (the
   ingestion step copies `Source/` from the workspace into the stage).

Run the scripts in order:

| #   | Script                           | Role                           | What it does                                                                   |
| --- | -------------------------------- | ------------------------------ | ------------------------------------------------------------------------------ |
| 1   | `sql/00_setup.sql`               | `ACCOUNTADMIN` → `EV_ENGINEER` | Roles, database, schemas, Time Travel per layer, resource monitor, tags        |
| 2   | `sql/01_external_volume_gcs.sql` | `ACCOUNTADMIN`                 | External volume on GCS + verification                                          |
| 3   | `sql/02_bronze.sql`              | `EV_ENGINEER`                  | Stage, file format, Bronze tables, Snowpark ingestion procedure and first load |
| 4   | `sql/03_silver.sql`              | `EV_ENGINEER`                  | Silver Dynamic Iceberg Tables, DQ rules catalog and quarantine                 |
| 5   | `dbt build --project-dir dbt_ev` | `EV_ENGINEER` (profile)        | Gold star schema + aggregated fact as incremental Dynamic Tables, 21 tests     |
| 6   | `sql/04_orchestration.sql`       | `EV_ENGINEER`                  | Upload event (stage AUTO_REFRESH + stream) and Task DAG with finalizer         |
| 7   | `sql/05_dq_monitoring.sql`       | `EV_ENGINEER`                  | Data Metric Functions + expectations on Bronze/Silver/Gold; `OPS.V_DQ_RESULTS` |
| 8   | `sql/06_alerts.sql`              | `ACCOUNTADMIN` → `EV_ENGINEER` | Email integration + serverless hourly alert over `OPS.V_PIPELINE_ISSUES`       |
| 9   | `sql/07_cost_views.sql`          | `EV_ENGINEER`                  | Cost views (credits/USD by service, serverless, Cortex Code, transfer, storage)|
| 10  | `sql/08_share.sql`               | `ACCOUNTADMIN`                 | Gold share + private listing with cross-region auto-fulfillment (DW49088)      |
| 11  | `sql/09_demo_controls.sql`       | `EV_ENGINEER`                  | Live-demo controls: staged March file, load/reset procedures, `OPS.V_DEMO_STATE` |
| 12  | `ev_insights_app/` (Workspace **Run**) | `SYSADMIN` (inherits `EV_ENGINEER`) | Streamlit app: 5 tabs + live load/reset buttons (tab 1)     |

All scripts are re-runnable: tables use `IF NOT EXISTS`, the ingestion
procedure skips files already loaded, and Dynamic Tables use `CREATE OR ALTER`
(no reinitialization when the definition is unchanged).

Monthly load: put the new export under `@EV_DEMO.RAW.EV_LANDING/ev_population/`.
The upload event reaches `RAW.EV_LANDING_FILES_STREAM` in ~1–2.5 min and triggers
the Task DAG `OPS.T_INGEST` → `T_REFRESH_SILVER` / `T_REFRESH_GOLD` →
finalizer `T_FINALIZE` (reconciliation, one row per run in `OPS.PIPELINE_RUNS`).
To process pending files immediately: `EXECUTE TASK EV_DEMO.OPS.T_INGEST AWAIT;`
(skipped when nothing is pending). Silver and Gold Dynamic Tables keep
`TARGET_LAG = DOWNSTREAM`; the DAG refreshes the leaves.

Live demo (app tab 1): **Load March 2023** calls `OPS.SP_DEMO_LOAD_MARCH()` (copy from
`RAW.EV_DEMO_STAGING` + directory refresh + `EXECUTE TASK`, ~30–60 s end to end);
**Reset** removes the landing file and calls `OPS.SP_DEMO_RESET_MARCH()` (pauses the
root task, deletes snapshot 2023-03-31 from Bronze, incremental refresh of the leaves,
reconciliation, back to Jan + Feb). Every action is logged in `OPS.DEMO_ACTIONS`.

Gold notes: keys are deterministic MD5 hashes; `FACT_AGG_MODEL_CITY.vehicles`
is semi-additive over time (sum across models/cities, never across snapshots);
averages = `*_sum / *_cnt`. GEOGRAPHY is exposed in `V_GEOGRAPHY_POINT` because
Dynamic Tables with GEOGRAPHY columns are full-refresh only.

## Tests

| File                                      | Purpose                                                                                                    |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `tests/test_bronze_silver_validation.sql` | Read-only acceptance checks (inventory, refresh modes, reconciliation, keys, Iceberg location, RBAC, cost) |
| `tests/test_incremental_monthly_load.sql` | Proves a new monthly file is processed incrementally end to end (Bronze → Silver → Gold)                    |
| `dbt_ev/tests/` + `schema.yml`            | Keys, relationships, `COUNT(*) = COUNT(DISTINCT)` at aggregate grain, Gold ⇄ Silver reconciliation        |
| `tests/test_dq_quarantine.sql`            | Negative test: defective records are quarantined and kept out of Silver                                    |
| `tests/check_sp_in_sync.py`               | Fails if the procedure body in `sql/02_bronze.sql` drifts from `snowpark/ingest_socrata.py`                |
| `tests/test_streamlit_app.py`             | Headless run of the app (`AppTest`, real account): 5 tabs × every snapshot, no exceptions; `--cycle` clicks Load → waits for the DAG → Reset |
