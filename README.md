# medallion-ev

Medallion pipeline (Bronze / Silver / Gold) on Snowflake for the Washington
State **Electric Vehicle Population** dataset (Socrata JSON export), built with
Cortex Code in Snowsight for the Snowflake SI Partner Solutions Engineer panel.

> Status: Bronze and Silver complete (incremental, Iceberg on GCS). Gold,
> orchestration, sharing, semantic model and apps are in progress. Full
> architecture documentation (diagram, alternatives, CI/CD) will be added in
> `docs/`.

## Architecture at a glance

| Layer     | Objects                                                                       | Format                                | Refresh                                 |
| --------- | ----------------------------------------------------------------------------- | ------------------------------------- | --------------------------------------- |
| Landing   | `RAW.EV_LANDING` (internal stage)                                             | JSON files                            | —                                       |
| Bronze    | `BRONZE.EV_SOURCE_FILES`, `BRONZE.EV_SOURCE_ROWS`, `BRONZE.SP_INGEST_SOCRATA` | Native                                | Snowpark procedure, idempotent per file |
| Silver    | `SILVER.EV_VEHICLE`, `SILVER.EV_VEHICLE_UTILITY`                              | Iceberg on GCS (`EV_GCS_ICEBERG_VOL`) | Dynamic Table, `INCREMENTAL`            |
| Silver DQ | `SILVER.EV_QUARANTINE`, `GOVERNANCE.DQ_RULES`                                 | Native                                | Dynamic Table, `INCREMENTAL`            |
| Gold      | star schema + aggregates                                                      | Native                                | planned                                 |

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

All scripts are re-runnable: tables use `IF NOT EXISTS`, the ingestion
procedure skips files already loaded, and Dynamic Tables use `CREATE OR ALTER`
(no reinitialization when the definition is unchanged).

Monthly load: put the new export under `@EV_DEMO.RAW.EV_LANDING/ev_population/`
and run `CALL EV_DEMO.BRONZE.SP_INGEST_SOCRATA('ev_population/');`. Silver
refreshes incrementally when its consumers request it (`TARGET_LAG = DOWNSTREAM`).

## Tests

| File                                      | Purpose                                                                                                    |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `tests/test_bronze_silver_validation.sql` | Read-only acceptance checks (inventory, refresh modes, reconciliation, keys, Iceberg location, RBAC, cost) |
| `tests/test_incremental_monthly_load.sql` | Proves a new monthly file is processed incrementally end to end                                            |
| `tests/test_dq_quarantine.sql`            | Negative test: defective records are quarantined and kept out of Silver                                    |
| `tests/check_sp_in_sync.py`               | Fails if the procedure body in `sql/02_bronze.sql` drifts from `snowpark/ingest_socrata.py`                |
