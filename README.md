# medallion-ev

Medallion pipeline (Bronze / Silver / Gold) on Snowflake for the Washington
State **Electric Vehicle Population** dataset (Socrata JSON export), built with
Cortex Code in Snowsight for the Snowflake SI Partner Solutions Engineer panel.

> Deploy: `deploy.sql` (single idempotent entry point, see How to run).
>
> Status: Part 1 (medallion, orchestration, DQ, alerts, cost, Iceberg, sharing,
> Streamlit), Part 2 (Semantic View, Cortex Agent, chat) and the Openflow CDC
> bonus (charging stations, Bronze to Gold, app, Semantic View and agent)
> implemented and tested. Open items are tracked in `docs/requirements_validation.md`
> (active: DEV/PROD; documentation phase: data-flow diagram, architecture, CI/CD).

## Architecture at a glance

| Layer     | Objects                                                                                                                                           | Format                                | Refresh                                 |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- | --------------------------------------- |
| Landing   | `RAW.EV_LANDING` (internal stage)                                                                                                                 | JSON files                            | —                                       |
| Bronze    | `BRONZE.EV_SOURCE_FILES`, `BRONZE.EV_SOURCE_ROWS`, `BRONZE.SP_INGEST_SOCRATA`                                                                     | Native                                | Snowpark procedure, idempotent per file |
| Silver    | `SILVER.EV_VEHICLE`, `SILVER.EV_VEHICLE_UTILITY`                                                                                                  | Iceberg on GCS (`EV_GCS_ICEBERG_VOL`) | Dynamic Table, `INCREMENTAL`            |
| Silver DQ | `SILVER.EV_QUARANTINE`, `GOVERNANCE.DQ_RULES`                                                                                                     | Native                                | Dynamic Table, `INCREMENTAL`            |
| Bronze (CDC) | `BRONZE_AFDC.EV_CHARGING_STATION`, `BRONZE_AFDC.LOAD_LOG` (AFDC charging stations from Snowflake Postgres)                                    | Native (Openflow-owned)               | Openflow PostgreSQL CDC, soft deletes   |
| Silver (CDC) | `SILVER.EV_CHARGING_STATION` (+ DQ `SILVER.EV_STATION_QUARANTINE`, native)                                                                    | Iceberg on GCS (`EV_GCS_ICEBERG_VOL`) | Dynamic Table, `INCREMENTAL`, `DOWNSTREAM` |
| Gold (CDC) | `DIM_CHARGING_STATION`, `FACT_CHARGING_COUNTY`, `V_CHARGING_COUNTY_SNAPSHOT` (dbt, tag `charging`)                                             | Native                                | dbt → Dynamic Table, `INCREMENTAL`, 15 min |
| Gold      | `DIM_MODEL`, `DIM_GEOGRAPHY`, `DIM_UTILITY`, `DIM_SNAPSHOT`, `FACT_EV_REGISTRATION`, `BRIDGE_REGISTRATION_UTILITY`, `FACT_AGG_MODEL_CITY` + views | Native                                | dbt → Dynamic Table, `INCREMENTAL`      |

Key decisions (consolidated trade-offs per component in `docs/trade_offs.md`;
daily details in `docs/cortex_code_journey/`):

- Socrata positional JSON is parsed at **ingestion** (Snowpark) so Silver is
  plain SQL with **incremental** refresh: each monthly file only processes its
  own rows.
- **Silver in Apache Iceberg** for external engines; **Gold native** for
  Fail-safe and Snowflake-internal consumption (Semantic View, Agent,
  Streamlit, Data Sharing).
- Silver keeps **all monthly snapshots**: key `(dol_vehicle_id, snapshot_date)`.

### Charging stations: trade-offs

| Decision | Why | Cost / limit |
| --- | --- | --- |
| Openflow log-based CDC (Postgres WAL → Bronze) | Inserts, updates and deletes land in Bronze in seconds, without polling or full reloads | Openflow control pool runs 24 h; runtime only in the 08–20 h window |
| Snowflake Postgres as the source, not API → Bronze | Simulates a real OLTP system of record; shows Postgres + Openflow in the same account | One more service (`EV_PG`) to run and pay for |
| Soft deletes (`_SNOWFLAKE_DELETED`) | Removed stations keep their history in Bronze and Silver (`is_active = FALSE`) | Gold filters active rows; tables only grow |
| `row_hash` without NREL `updated_at` | NREL bumps `updated_at` on unchanged rows; hashing it created ~2,800 false updates per load | A change only in `updated_at` is not replicated |
| Daily 97–99% random sample, seeded by date | Real inserts/deletes every day for the demo; same date = same sample | Demo-only behavior; production would load the full set |
| Silver DQ quarantine as `UNION ALL` per rule | `LATERAL FLATTEN` over the CDC table failed incremental refresh (internal error 300010) | One branch per rule in the DT definition |
| County by geometry (`CONTAINS`, else `NEAREST`) | Consistent with the map shapes; does not depend on the API's free-text county | 8 stations outside every polygon get the nearest county |
| 2023 EV snapshots × 2026 stations | Accepted simplification for the demo: no period alignment | EVs per charger mixes two dates |
| Silver as Iceberg on GCS, Gold native | Same open-format decision as the EV pipeline | Cross-cloud writes; no Fail-safe on Iceberg |

The same table is in the app (tab 1, Lineage → "Charging stations (Openflow CDC)",
expander "Design trade-offs"), next to the end-to-end flow.

## Repository layout

```
deploy.sql                   single deploy entry point (config block + step list)
demo_script.sql              SQL walkthrough for the live demo
Source/                      source files (EV JSON exports Jan/Feb/Mar 2023, ISO 3780 WMI ranges)
sql/                         deployment steps (run by deploy.sql), teardown of account objects
snowpark/ingest_socrata.py   Snowpark ingestion handler (source of truth)
dbt_ev/                      dbt project for Gold (models, tests, macros; charging models in gold/charging/)
ev_insights_app/             Streamlit app (container runtime)
openflow/                    PostgreSQL JDBC driver for the Openflow CDC connector (step 16)
tests/                       SQL tests, fixtures, app/Semantic View/agent tests, repo checks
docs/trade_offs.md           consolidated trade-offs per component
docs/requirements_validation.md  requirements vs implementation, open items
docs/new_account_checklist.md    checklist to deploy in a new account
docs/cortex_code_journey/    daily log: prompts, decisions, trade-offs
```

## How to run

Prerequisites:

1. Snowflake account (Enterprise or higher) and a user with `ACCOUNTADMIN`.
2. GCS bucket `ev-demo-iceberg` (region `us-west1`, Standard class, uniform
   access, versioning on) and a custom IAM role with `storage.buckets.get` and
   `storage.objects.{create,delete,get,list}`. Several accounts can share the
   bucket: each Iceberg table writes to its own `<BASE_LOCATION>.<random>/` folder.
3. This repository opened as a Git workspace named `medallion-ev` (another name:
   set `workspace` in `deploy.sql`).

Deploy (one statement, idempotent; re-running on a ready account changes nothing):

```sql
EXECUTE IMMEDIATE FROM 'snow://workspace/USER$.PUBLIC."medallion-ev"/versions/live/deploy.sql';
```

Before the first run in a new account, review the config block at the top of
`deploy.sql` (warehouse, alert email, listing consumer, GCS URL, credit price...).
Empty values are derived at run time (e.g. `admin_user` = the deploying user,
`alert_email` = that user's email). The effective values are stored in
`OPS.DEPLOY_CONFIG`.

The run stops with an explicit error when a manual step is missing; fix it and
resume from that step with `USING (start_step => '<nn>')`
(`USING (only_step => '<nn>')` runs one step, `DRY_RUN = TRUE` shows the SQL):

| Step  | Manual action                                                                                                        |
| ----- | -------------------------------------------------------------------------------------------------------------------- |
| `01`  | Grant the custom IAM role on the bucket to `STORAGE_GCP_SERVICE_ACCOUNT` (`DESC EXTERNAL VOLUME EV_GCS_ICEBERG_VOL`) |
| `06`  | Verify the alert email in Snowsight (user menu > Settings > Email)                                                   |
| `08`  | Cross-region listing: auto-fulfillment enabled by ORGADMIN, or `enable_auto_fulfillment = 'Y'` in `deploy.sql`       |
| `03c` | Optional county map: Get the free Marketplace listing GZTYZ7P39MY (database name = `census_db`)                      |
| `14`  | `ai_budget_email` must be the verified e-mail of a user of the account                                               |
| `15`  | Optional charging stations: secret `EV_DEMO.OPS.AFDC_API_KEY` (free NREL key) and Snowflake Postgres in the region, or `charging_enabled = 'false'` |
| `16`  | Optional Openflow CDC: Openflow gen 2 enabled (terms accepted), driver `openflow/postgresql-42.7.10.jar` in the Workspace; first run ~20 min; or `openflow_enabled = 'false'` |

Steps (`sql/`, run by `deploy.sql` in this order; each file is a Jinja template
that receives the config through `USING`):

| #     | Script                       | Role                           | What it does                                                                                                                         |
| ----- | ---------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------ |
| `00`  | `00_setup.sql`               | `ACCOUNTADMIN` → `EV_ENGINEER` | Roles, warehouse, database, schemas, Time Travel per layer, resource monitor, Cortex cross-region, tags, `OPS.DEPLOY_CONFIG`         |
| `01`  | `01_external_volume_gcs.sql` | `ACCOUNTADMIN`                 | External volume on GCS + URL and access verification                                                                                 |
| `02`  | `02_bronze.sql`              | `EV_ENGINEER`                  | Stage, file format, Bronze tables, Snowpark ingestion procedure and January load                                                     |
| `03`  | `03_silver.sql`              | `EV_ENGINEER`                  | Silver Dynamic Iceberg Tables, DQ rules catalog and quarantine                                                                       |
| `03b` | `03b_gold_dbt.sql`           | `EV_ENGINEER`                  | dbt project object `GOLD.DBT_EV` (from `dbt_ev/`) + build: Gold star schema, aggregated fact, views, 22 tests                        |
| `03c` | `03c_county_shapes.sql`      | `ACCOUNTADMIN` → `EV_ENGINEER` | `GOLD.DIM_COUNTY_SHAPE`: WA county outlines and centroids for the app map (from `census_db`)                                         |
| `04`  | `04_orchestration.sql`       | `EV_ENGINEER`                  | Upload event (stage AUTO_REFRESH on AWS + stream) and Task DAG with finalizer                                                        |
| `05`  | `05_dq_monitoring.sql`       | `EV_ENGINEER`                  | Data Metric Functions + expectations on Bronze/Silver/Gold; `OPS.V_DQ_RESULTS`                                                       |
| `06`  | `06_alerts.sql`              | `ACCOUNTADMIN` → `EV_ENGINEER` | Email integration + serverless hourly alert over `OPS.V_PIPELINE_ISSUES`                                                             |
| `07`  | `07_cost_views.sql`          | `EV_ENGINEER`                  | Cost views (by service, serverless, Cortex Code, Cortex AI, transfer, storage, month to date, per load, per user)                    |
| `08`  | `08_share.sql`               | `EV_ENGINEER` → `ACCOUNTADMIN` | Secure share views (salted `vehicle_key`) + Gold shares + private listings (drafts) to `listing_consumer`                            |
| `09`  | `09_demo_controls.sql`       | `EV_ENGINEER`                  | Live-demo controls: staged March file, load/reset procedures, `OPS.V_DEMO_STATE`                                                     |
| `12`  | `12_streamlit_app.sql`       | `EV_ENGINEER`                  | Streamlit app `SEMANTIC.EV_INSIGHTS_APP` (container runtime) from `ev_insights_app/`; idle shutdown `app_idle_seconds`               |
| `14`  | `14_finops_guardrails.sql`   | `ACCOUNTADMIN`                 | AI quota `OPS.EV_AI_QUOTA` (per user, blocks), group budget `OPS.EV_AI_BUDGET`, tag `OPS.FINOPS_GROUP`, `OPS.SP_FINOPS_GUARDRAILS()` |
| `15`  | `15_charging_postgres.sql`   | `ACCOUNTADMIN` → `EV_ENGINEER` | Snowflake Postgres `<env_prefix>_PG` + ingress/egress + `BRONZE.SP_LOAD_AFDC_TO_PG()` and daily task `OPS.T_LOAD_AFDC_PG` (AFDC API, CDC demo source) |
| `16`  | `16_openflow_cdc.sql`        | `ACCOUNTADMIN` → `EV_OPENFLOW_ADMIN` → `EV_ENGINEER` | Openflow deployment `<env_prefix>_OPENFLOW`, runtime `<env_prefix>_PG_CDC_RUNTIME` (SMALL S1), PostgreSQL CDC connector `OPENFLOW.<env_prefix>_AFDC_CDC` → `BRONZE_AFDC`; window tasks `OPS.T_OPENFLOW_WINDOW_ON/OFF` |
| `17`  | `17_charging_silver.sql`     | `ACCOUNTADMIN` → `EV_ENGINEER` | `SELECT` + `CHANGE_TRACKING` on the Openflow-owned Bronze; station DQ rules; `SILVER.EV_CHARGING_STATION` (Iceberg) + `SILVER.EV_STATION_QUARANTINE` (skipped when `openflow_enabled = 'false'`) |
| `18`  | `18_charging_gold.sql`       | `EV_ENGINEER`                  | dbt `build --select tag:charging --vars "{charging_gold: true}"`: `GOLD.DIM_CHARGING_STATION`, `GOLD.FACT_CHARGING_COUNTY`, `GOLD.V_CHARGING_COUNTY_SNAPSHOT` (skipped without Openflow or county shapes) |
| `19`  | `19_charging_demo.sql`       | `ACCOUNTADMIN` → `EV_ENGINEER` | Live CDC demo: `OPS.SP_OPENFLOW_STATUS()` (read-only state for the app) and `OPS.SP_DEMO_AFDC_CHANGE('SIMULATE' \| 'RESTORE')` (refused outside the Openflow window) |
| `10`  | `10_semantic.sql`            | `EV_ENGINEER`                  | Semantic View `SEMANTIC.EV_REGISTRATIONS_SV` (semi-additive metrics, 15 verified queries; + charging tables, metrics and 6 VQRs when step 18 built them)                                            |
| `11`  | `11_agent.sql`               | `EV_ENGINEER`                  | Cortex Agent `SEMANTIC.EV_ASSISTANT` (charging stations in scope when the Semantic View has them); `USAGE` to `EV_ANALYST`                                                                        |
| `13`  | `13_demo_baseline.sql`       | `EV_ENGINEER`                  | February load through the Task DAG (demo baseline Jan + Feb) + `OPS.SP_DEMO_READINESS()` (runs last)                  |

The deploy ends with the readiness check (one row per check, PASS / WARN / FAIL:
snapshots, reconciliation, last DAG run, March staged, tasks, Dynamic Tables,
alert, Iceberg volume, Semantic View + agent, app, cost guardrails, charging stations Postgres, Openflow CDC,
charging stations Silver, charging stations Gold, listings: 16 checks). Before a demo:
`CALL EV_DEMO.OPS.SP_DEMO_READINESS();` (as `ACCOUNTADMIN` to include listings).
`start_step` follows the order of the step list (not text order): 09, 12, 14–19, 10, 11, 13.
Semantic View and agent (10, 11) run after the charging Gold (18) so they include it when it exists;
each one checks at run time and creates the variant without charging otherwise.

Cost guardrails (step 14): users granted (directly) one of `ai_quota_roles` get
`ai_quota_monthly_credits` of AI per month (AI Functions, Cortex Agents, CoWork and
Cortex Code), an e-mail at 80% and 100%, and are blocked at 100%. To release a
blocked user, raise the limit: `CALL EV_DEMO.OPS.EV_AI_QUOTA!SET_PER_USER_LIMIT(<n>, 'MONTHLY');`
The group budget sums the same users (tag `OPS.FINOPS_GROUP`) and only notifies.
The warehouse stays under the resource monitor (step 00). Calls made through the
app run as Snowflake-managed service users and are not covered by the quota.
Streamlit apps accept an idle shutdown of 24 h to 7 days only.

Charging stations (step 15, source of the Openflow CDC demo): `BRONZE.SP_LOAD_AFDC_TO_PG()`
reads every Washington electric station from the AFDC API (`developer.nlr.gov`) once a
day and writes `afdc.ev_charging_station` (primary key `id`) in the Snowflake Postgres
instance `<env_prefix>_PG`. For the demo it keeps a random 97–99% of the stations
(`afdc_sim_min_pct`..`afdc_sim_max_pct`, seed = load date), so every daily load inserts and
deletes a few percent of the rows; the same day always gives the same sample (re-runs
change nothing); `0`/`0` copies the source exactly. Run log: `OPS.AFDC_LOAD_RUNS` (and
`afdc.load_log` in Postgres). Ingress allows only this account's Snowflake egress IPs
(refreshed monthly by `OPS.T_PG_REFRESH_INGRESS`); TLS is verified against the account's
Postgres root CA. Suspend/resume the instance outside demos with
`CALL EV_DEMO.OPS.SP_PG_SET_STATE('SUSPEND' | 'RESUME');` (the load resumes it).
The instance, its network policy and the integration are **account-level objects**:
`DROP DATABASE EV_DEMO` does not remove them and the instance keeps billing; remove them
with `sql/teardown_account_objects.sql` (manual, `ACCOUNTADMIN`).

Openflow CDC (step 16): the Openflow gen 2 PostgreSQL CDC connector `EV_DEMO.OPENFLOW.<env_prefix>_AFDC_CDC`
replicates `afdc.ev_charging_station` and `afdc.load_log` (publication `ev_afdc_pub`, slot
`ev_afdc_slot`, replication role `openflow_cdc`) into `EV_DEMO.BRONZE_AFDC`: initial snapshot,
then logical replication; merges into the destination tables run every minute on
`<env_prefix>_OPENFLOW_WH` only when changes are waiting. Step 16 requests XSMALL with 60 s
auto-suspend (`CREATE … IF NOT EXISTS`); in `ROCQMRF.VX45265` the warehouse exists as an
**Adaptive** warehouse (no size or auto-suspend, billed per query), under `EV_DEMO_RM`. Deletes are
soft: filter `NOT _SNOWFLAKE_DELETED`. Smallest infrastructure: runtime SMALL tier S1, 1 node; the
deployment's control pool bills 24 h while it exists (not suspendable). Operating window
(`openflow_window_*`, default 08:00–20:00 America/Sao_Paulo): `OPS.T_OPENFLOW_WINDOW_ON` resumes
Postgres and the runtime, `OPS.T_OPENFLOW_WINDOW_OFF` suspends both; changes made outside the
window wait in the replication slot. Manual control: `CALL EV_DEMO.OPS.SP_OPENFLOW_SET_STATE('SUSPEND' | 'RESUME' | 'STATUS');`.
The connector is created once; later configuration changes go through the Openflow UI or the gen 2
config edit workflow. Logs: event table `EV_DEMO.OPENFLOW.EVENTS`.

Charging stations Silver (step 17): `SILVER.EV_CHARGING_STATION` is an incremental Dynamic Iceberg
Table over `BRONZE_AFDC.EV_CHARGING_STATION`, one row per station, **removed stations kept**
(`is_active = FALSE`, `removed_at`) so the CDC deletes stay visible; ports per level, `total_ports`,
`charger_class`, `location_wkt`. NREL `updated_at` is not carried, and it is also out of the
source `row_hash` (step 15), because NREL bumps it in bulk without attribute changes. DQ: 6 station rules in
`GOVERNANCE.DQ_RULES` (CRITICAL: id missing, coordinates outside WA; WARNING: no ports, state not
WA, status unmapped, name missing) in `SILVER.EV_STATION_QUARANTINE`, one `UNION ALL` branch per
rule: `LATERAL FLATTEN` in an incremental DT over this CDC table fails with an internal error.
The Bronze table belongs to the Openflow runtime role: step 17 grants `SELECT` to `EV_ENGINEER` and
sets `CHANGE_TRACKING`; re-run it if the connector recreates the table (check `CHARGING_SILVER`).
The Silver is `TARGET_LAG = DOWNSTREAM`: the charging Gold (step 18, 15 minutes) drives its refresh.

Charging stations Gold (step 18, dbt models with tag `charging`): `DIM_CHARGING_STATION` (one row per
active station; county by geometry: distance to each `DIM_COUNTY_SHAPE` outline, `county_match` =
`CONTAINS` or `NEAREST` for points on the coast or border), `FACT_CHARGING_COUNTY` (stations and
ports per county) and the view `V_CHARGING_COUNTY_SNAPSHOT` (EVs per snapshot x county vs stations,
`evs_per_port`, `evs_per_dc_fast_port`; all 39 counties). Demo simplification: the 2023 registration
snapshots are compared with **today's** AFDC stations, without period adjustment. The models are
disabled in the main build (`var('charging_gold', false)`), because step 03b runs before the
stations and the county shapes exist; step 18 builds them. Skipped (readiness WARN) without Openflow
or without the census listing.

Charging stations in the consumption layer: app tab 3 map gains **Chargers**, **Fast chargers** and
**EVs per charger** (`V_CHARGING_COUNTY_SNAPSHOT`, full card on hover). Tabs 1 (Lineage), 5 (Operations)
and 6 (Data quality) have a **Pipeline** selector, "EV registrations (batch)" / "Charging stations (Openflow
CDC)": the CDC view of tab 5 shows the live flow (AFDC API → Postgres → Openflow → Bronze → Silver → Gold),
KPIs (CDC latency, window), changes per load, latest inserts/deletes and **Simulate a change at the source** /
**Restore today's data** (step 19); tab 6 shows the station rules and quarantine, freshness and the
Postgres = Bronze = Silver = Gold reconciliation; tab 1 the lineage and the design trade-offs. Semantic View:
`charging_by_county` (EVs already aggregated per county, so EVs per charger never fans out) and
`charging_stations`; 6 charging verified queries (2 onboarding); agent instructions say stations are
today's AFDC data and EVs per charger is an approximation.

Idempotency: tables, stages and shares use `IF NOT EXISTS`; Dynamic Tables and
tasks use `CREATE OR ALTER` (no reinitialization when unchanged); views,
procedures, agent, Semantic View and app use `CREATE OR REPLACE`; rules and
config use `MERGE`; source files are copied only when missing (no spurious
upload event); the ingestion procedure skips files already loaded; existing
listings keep their manifest and state unless `update_listings = 'Y'`.
Top-level scripting blocks never use `RETURN`: under `EXECUTE IMMEDIATE FROM`
it ends the whole file.

Outside the deploy: the Workspace **Run** preview of the app uses
`ev_insights_app/snowflake.yml` (same app name `EV_INSIGHTS_APP`); dbt can also
run in the Workspace (`dbt_ev/`, warehouse from the session). Iceberg files of a
dropped `EV_DEMO` stay in the bucket until removed in GCS.

Monthly load: put the new export under `@EV_DEMO.RAW.EV_LANDING/ev_population/`.
The upload event reaches `RAW.EV_LANDING_FILES_STREAM` in ~1–2.5 min and triggers
the Task DAG `OPS.T_INGEST` → `T_REFRESH_SILVER` / `T_REFRESH_GOLD` →
finalizer `T_FINALIZE` (reconciliation, one row per run in `OPS.PIPELINE_RUNS`).
To process pending files immediately: `EXECUTE TASK EV_DEMO.OPS.T_INGEST AWAIT;`
(skipped when nothing is pending). Silver and Gold Dynamic Tables keep
`TARGET_LAG = DOWNSTREAM`; the DAG refreshes the leaves.

Live demo (app tab "2. Monthly adoption"): **Load March 2023** calls `OPS.SP_DEMO_LOAD_MARCH()` (copy from
`RAW.EV_DEMO_STAGING` + directory refresh + `EXECUTE TASK`, ~30–60 s end to end);
**Reset** removes the landing file and calls `OPS.SP_DEMO_RESET_MARCH()` (pauses the
root task, deletes snapshot 2023-03-31 from Bronze, incremental refresh of the leaves,
reconciliation, back to Jan + Feb). Every action is logged in `OPS.DEMO_ACTIONS`.

Conversational analytics (Part 2):

```
business user ─► Streamlit "Ask (AI)" tab ─► SNOWFLAKE.CORTEX.DATA_AGENT_RUN (full history = multi-turn)
                                              │
                    Cortex Agent SEMANTIC.EV_ASSISTANT (response rules: language, month, caveats)
                      ├─ EV_Analyst  = Cortex Analyst over SEMANTIC.EV_REGISTRATIONS_SV
                      │                (semi-additive metrics, SQL rules, 21 verified queries:
                      │                 15 registrations + 6 charging stations)
                      │                ├─► GOLD.V_FACT_REGISTRATION_SV + DIM_MODEL / DIM_GEOGRAPHY / DIM_SNAPSHOT
                      │                └─► GOLD.V_CHARGING_COUNTY_SNAPSHOT + DIM_CHARGING_STATION (step 18)
                      └─ data_to_chart (Vega-Lite from the Analyst result)
answer = text + chart + table + generated SQL (verified query flag) + follow-up suggestions
```

`EV_ANALYST` needs only `USAGE` on the agent and `SELECT` on the Semantic View.
AI cost per product: `OPS.V_COST_CORTEX_AI`. Extension options (more tools, CRM/ERP,
threads/MCP) are discussed in `docs/cortex_code_journey/2026-12-13.md`.

Gold notes: keys are deterministic MD5 hashes; `FACT_AGG_MODEL_CITY.vehicles`
is semi-additive over time (sum across models/cities, never across snapshots);
averages = `*_sum / *_cnt`. GEOGRAPHY is exposed in `V_GEOGRAPHY_POINT` because
Dynamic Tables with GEOGRAPHY columns are full-refresh only.

## Tests

| File                                      | Purpose                                                                                                                                                                                    |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `tests/test_bronze_silver_validation.sql` | Read-only acceptance checks (inventory, refresh modes, reconciliation, keys, Iceberg location, RBAC, cost)                                                                                 |
| `tests/test_incremental_monthly_load.sql` | Proves a new monthly file is processed incrementally end to end (Bronze → Silver → Gold)                                                                                                   |
| `dbt_ev/tests/` + `schema.yml`            | Keys, relationships, `COUNT(*) = COUNT(DISTINCT)` at aggregate grain, Gold ⇄ Silver reconciliation                                                                                         |
| `tests/test_dq_quarantine.sql`            | Negative test: defective records are quarantined and kept out of Silver                                                                                                                    |
| `tests/check_sp_in_sync.py`               | Fails if the procedure body in `sql/02_bronze.sql` drifts from `snowpark/ingest_socrata.py`                                                                                                |
| `tests/test_streamlit_app.py`             | Headless run of the app (`AppTest`, real account): 8 tabs × every snapshot, no exceptions; CDC view of tabs 1, 5 and 6; 2-turn chat (number, SQL, follow-up context); `--cycle` clicks Load → waits for the DAG → Reset |
| `tests/test_semantic_view.py`             | Cortex Analyst accuracy: 15 questions (PT/EN, with traps; 3 on charging stations) → runs the generated SQL and compares with a reference query on Gold                                                         |
| `tests/test_agent.py`                     | Cortex Agent via `DATA_AGENT_RUN` as `EV_ANALYST`: expected number in the answer text + required caveats (month, EV-fleet share, CAFV unknowns, MSRP sample, chargers in Seattle as today's AFDC data, out-of-scope)                 |
