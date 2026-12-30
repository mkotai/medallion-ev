# EV_DEMO insights: adoption, territory, range/price and pipeline health.
# Reads Gold (business tabs) and OPS/GOVERNANCE (technical tab) as the app owner role.
import html
import json
import os
from itertools import pairwise

import altair as alt
import pandas as pd
import streamlit as st

st.set_page_config(page_title="EV_DEMO Insights", layout="wide")

conn = st.connection("snowflake", ttl=os.getenv("SNOWFLAKE_CONNECTION_TTL"))
# Every conn.query() passes ttl=0: without it Streamlit keeps its own cache of the result forever,
# so clearing a load_* cache (auto refresh, demo load/reset) would still return the old rows.
# Caching is done only by @st.cache_data on the loaders.

MIN_RANGE_SAMPLE = 30  # min vehicles with known range for a model to be ranked
BRT = "America/Sao_Paulo"  # GMT-3 (no DST since 2019); timestamps shown in tabs 5 and 7


def numeric(df: pd.DataFrame, cols: list) -> pd.DataFrame:
    # Snowflake NUMBER arrives as Decimal; charts need floats to treat it as quantitative
    return df.astype({c: "float64" for c in cols})


# ---------- Loaders (aggregated in SQL; small results) ----------

@st.cache_data(ttl="1h")
def load_snapshots() -> pd.DataFrame:
    return conn.query(
        "SELECT snapshot_date, vehicles FROM EV_DEMO.GOLD.DIM_SNAPSHOT ORDER BY snapshot_date", ttl=0)


@st.cache_data(ttl="1h")
def load_adoption() -> pd.DataFrame:
    return conn.query(
        """
        SELECT a.snapshot_date, m.ev_type_code,
               SUM(a.vehicles) AS vehicles, SUM(a.cafv_eligible) AS cafv_eligible
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a
        JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key)
        GROUP BY 1, 2 ORDER BY 1, 2
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_make_mom() -> pd.DataFrame:
    # Net change per make between the last two snapshots
    return conn.query(
        """
        WITH s AS (
            SELECT snapshot_date, DENSE_RANK() OVER (ORDER BY snapshot_date DESC) AS rk
            FROM EV_DEMO.GOLD.DIM_SNAPSHOT
        )
        SELECT m.make,
               SUM(IFF(s.rk = 1, a.vehicles, 0)) AS current_vehicles,
               SUM(IFF(s.rk = 2, a.vehicles, 0)) AS previous_vehicles,
               current_vehicles - previous_vehicles AS net_change
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a
        JOIN s USING (snapshot_date)
        JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key)
        WHERE s.rk <= 2
        GROUP BY 1 ORDER BY ABS(net_change) DESC LIMIT 5
        """, ttl=0)


# Per-snapshot loaders return all snapshots (few rows each) and are filtered in pandas,
# so no bind parameters are needed.

@st.cache_data(ttl="1h")
def load_territory_all() -> pd.DataFrame:
    return conn.query(
        """
        SELECT a.snapshot_date, c.county,
               SUM(a.bev_vehicles) AS bev,
               SUM(a.vehicles - a.bev_vehicles) AS phev,
               SUM(a.vehicles) AS vehicles,
               ROUND(100 * SUM(a.bev_vehicles) / NULLIF(SUM(a.vehicles), 0), 1) AS bev_share_pct
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a
        JOIN EV_DEMO.GOLD.V_DIM_CITY c USING (city_key)
        WHERE c.in_wa
        GROUP BY 1, 2 ORDER BY 1, 5 DESC
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_charging_county_all() -> pd.DataFrame:
    # Built by sql/18_charging_gold.sql (dbt tag charging): today's AFDC stations per county against
    # the EVs of each snapshot. Missing when Openflow is off or the census listing is absent.
    try:
        return conn.query(
            """
            SELECT snapshot_date, county, stations, total_ports, dc_fast_ports,
                   ROUND(evs_per_port, 2) AS evs_per_port, ROUND(evs_per_dc_fast_port, 2) AS evs_per_dc_fast_port
            FROM EV_DEMO.GOLD.V_CHARGING_COUNTY_SNAPSHOT
            """, ttl=0)
    except Exception:  # noqa: BLE001 - optional layer: the map falls back to EVs only
        return pd.DataFrame(columns=["SNAPSHOT_DATE", "COUNTY", "STATIONS", "TOTAL_PORTS", "DC_FAST_PORTS",
                                     "EVS_PER_PORT", "EVS_PER_DC_FAST_PORT"])


@st.cache_data(ttl="1h")
def load_county_shapes() -> pd.DataFrame:
    # Built by sql/03c_county_shapes.sql; empty when the census listing is not installed
    return conn.query("SELECT county, geojson, lon, lat FROM EV_DEMO.GOLD.DIM_COUNTY_SHAPE", ttl=0)


@st.cache_data(ttl="1h")
def load_range_by_model_all() -> pd.DataFrame:
    # Model = make + model across model years
    return conn.query(
        """
        SELECT a.snapshot_date, m.make || ' ' || m.model AS model_name, m.ev_type_code,
               SUM(a.vehicles) AS vehicles,
               SUM(a.range_known_cnt) AS range_known,
               ROUND(SUM(a.range_sum) / NULLIF(range_known, 0), 0) AS avg_range_mi,
               ROUND(100 * range_known / NULLIF(SUM(a.vehicles), 0), 1) AS coverage_pct
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a
        JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key)
        WHERE m.model_known
        GROUP BY 1, 2, 3
        HAVING range_known >= 30
        ORDER BY 1, avg_range_mi DESC
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_msrp_models_all() -> pd.DataFrame:
    return conn.query(
        """
        SELECT a.snapshot_date, m.make, m.model, m.ev_type_code,
               MIN(m.model_year) || '-' || MAX(m.model_year) AS model_years,
               SUM(a.msrp_known_cnt) AS vehicles_with_msrp,
               ROUND(SUM(a.msrp_sum) / NULLIF(vehicles_with_msrp, 0), 0) AS avg_msrp_usd,
               ROUND(SUM(a.range_sum) / NULLIF(SUM(a.range_known_cnt), 0), 0) AS avg_range_mi
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a
        JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key)
        GROUP BY 1, 2, 3, 4
        HAVING vehicles_with_msrp > 0
        ORDER BY 1, avg_msrp_usd
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_msrp_coverage_all() -> pd.DataFrame:
    return conn.query(
        """
        SELECT snapshot_date, SUM(msrp_known_cnt) AS with_msrp, SUM(vehicles) AS vehicles
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY
        GROUP BY 1
        """, ttl=0)


def for_snapshot(df: pd.DataFrame, snapshot_date) -> pd.DataFrame:
    return df[df["SNAPSHOT_DATE"] == snapshot_date].drop(columns="SNAPSHOT_DATE").reset_index(drop=True)


@st.cache_data(ttl="10m")
def load_files() -> pd.DataFrame:
    return conn.query(
        """
        SELECT snapshot_date, file_name, file_rows, ROUND(file_size / 1e6, 1) AS size_mb,
               schema_hash,
               CONVERT_TIMEZONE('America/Sao_Paulo', loaded_at)::TIMESTAMP_NTZ AS loaded_at_brt
        FROM EV_DEMO.BRONZE.EV_SOURCE_FILES ORDER BY loaded_at DESC
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_runs() -> pd.DataFrame:
    return conn.query(
        """
        SELECT CONVERT_TIMEZONE('America/Sao_Paulo', started_at)::TIMESTAMP_NTZ AS started_at_brt,
               CONVERT_TIMEZONE('America/Sao_Paulo', finished_at)::TIMESTAMP_NTZ AS finished_at_brt,
               DATEDIFF(second, started_at, finished_at) AS duration_s,
               status, files_loaded, bronze_rows, silver_rows, excluded_rows,
               gold_fact_rows, gold_agg_vehicles, critical_violations, reconciliation_ok,
               failed_tasks, graph_run_group_id
        FROM EV_DEMO.OPS.PIPELINE_RUNS ORDER BY started_at DESC
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_refresh_modes() -> pd.DataFrame:
    # Only DTs that exist today; history window max is 7 days for this function
    return conn.query(
        """
        SELECT h.schema_name || '.' || h.name AS dynamic_table, h.refresh_action, COUNT(*) AS refreshes
        FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(
                 DATA_TIMESTAMP_START => DATEADD(day, -6, CURRENT_TIMESTAMP()),
                 RESULT_LIMIT => 10000)) h
        JOIN EV_DEMO.INFORMATION_SCHEMA.TABLES t
          ON t.table_schema = h.schema_name AND t.table_name = h.name AND t.is_dynamic = 'YES'
        WHERE h.state = 'SUCCEEDED'
        GROUP BY 1, 2
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_dq() -> pd.DataFrame:
    return conn.query(
        """
        SELECT table_name, expectation_name, metric, value, status,
               CONVERT_TIMEZONE('America/Sao_Paulo', measurement_time)::TIMESTAMP_NTZ AS measurement_time_brt
        FROM EV_DEMO.OPS.V_DQ_RESULTS ORDER BY status, table_name
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_quarantine() -> pd.DataFrame:
    return conn.query(
        """
        SELECT q.snapshot_date, q.rule_code, r.severity, r.description,
               COUNT(*) AS rows_flagged, COUNT_IF(q.excluded_from_silver) AS rows_excluded
        FROM EV_DEMO.SILVER.EV_QUARANTINE q
        LEFT JOIN EV_DEMO.GOVERNANCE.DQ_RULES r USING (rule_code)
        GROUP BY 1, 2, 3, 4 ORDER BY 1 DESC, 5 DESC
        """, ttl=0)


# FinOps loaders read SNOWFLAKE.ACCOUNT_USAGE (slow, hours of latency anyway): cached 6 h
FINOPS_TTL = "6h"
FINOPS_LOADERS = {"load_cost", "load_cost_mtd", "load_cost_daily", "load_cost_by_user", "load_cost_per_load",
                  "load_guardrails", "load_cost_ai", "load_storage", "load_transfer"}


def clear_data_caches() -> None:
    # After a demo load/reset: refresh tabs 1-6, keep the slow FinOps cache (ACCOUNT_USAGE would not
    # show the new run yet anyway). "Refresh data" still clears everything.
    for name, fn in list(globals().items()):
        if name.startswith("load_") and name not in FINOPS_LOADERS and hasattr(fn, "clear"):
            fn.clear()
    # Re-baseline the auto refresh watcher: these caches already reflect the change it would detect
    st.session_state.pop("data_version", None)


@st.cache_data(ttl=FINOPS_TTL)
def load_cost() -> pd.DataFrame:
    return conn.query(
        "SELECT kind, item, under_resource_monitor, amount, unit, usd FROM EV_DEMO.OPS.V_COST_SUMMARY ORDER BY usd DESC NULLS LAST", ttl=0)


# ---------- Lineage tab (1): business pipeline, native + declared edges ----------
# Native edges: SNOWFLAKE.CORE.GET_LINEAGE (VIEW LINEAGE is granted to PUBLIC). OPS objects are
# left out: the tab shows the business pipeline only.
LINEAGE_LAYERS = {  # schema or node -> (cluster order, cluster label)
    "RAW": (1, "1. Landing"), "INGEST": (2, "2. Ingestion"), "BRONZE": (3, "3. Bronze"),
    "SILVER": (4, "4. Silver (Iceberg on GCS)"), "GOLD": (5, "5. Gold (dbt)"),
    "SEMANTIC": (6, "6. Semantic + AI"), "CONSUME": (7, "7. Consumption"), "EXTERNAL": (8, "External"),
    "SOURCE": (1, "1. Source (AFDC API -> Snowflake Postgres)"), "OPENFLOW": (2, "2. Openflow CDC"),
}
# Edges Snowflake lineage does not capture: (source, target, source kind, target kind)
DECLARED_EDGES = [
    ("RAW.EV_LANDING", "RAW.EV_LANDING_FILES_STREAM", "STAGE", "STREAM"),
    ("RAW.EV_LANDING_FILES_STREAM", "OPS.T_INGEST", "STREAM", "TASK"),
    ("OPS.T_INGEST", "BRONZE.SP_INGEST_SOCRATA", "TASK", "PROCEDURE"),
    ("BRONZE.SP_INGEST_SOCRATA", "BRONZE.EV_SOURCE_FILES", "PROCEDURE", "TABLE"),
    ("BRONZE.SP_INGEST_SOCRATA", "BRONZE.EV_SOURCE_ROWS", "PROCEDURE", "TABLE"),
    ("EV_GCS_ICEBERG_VOL", "SILVER.EV_VEHICLE", "EXTERNAL_VOLUME", "DYNAMIC_TABLE"),
    ("EV_GCS_ICEBERG_VOL", "SILVER.EV_VEHICLE_UTILITY", "EXTERNAL_VOLUME", "DYNAMIC_TABLE"),
    ("Marketplace: U.S. Census Block Groups", "GOLD.DIM_COUNTY_SHAPE", "MARKETPLACE", "TABLE"),
    ("GOLD.FACT_AGG_MODEL_CITY", "SEMANTIC.EV_INSIGHTS_APP", "DYNAMIC_TABLE", "STREAMLIT"),
    ("GOLD.DIM_COUNTY_SHAPE", "SEMANTIC.EV_INSIGHTS_APP", "TABLE", "STREAMLIT"),
    ("SEMANTIC.EV_ASSISTANT", "SEMANTIC.EV_INSIGHTS_APP", "CORTEX_AGENT", "STREAMLIT"),
    ("SEMANTIC.EV_REGISTRATIONS_SV", "SEMANTIC.EV_ASSISTANT", "SEMANTIC_VIEW", "CORTEX_AGENT"),
] + [
    (obj, "Shares: EV_DEMO_GOLD_SHARE, _V2", kind, "SHARE")
    for obj, kind in [("GOLD.DIM_GEOGRAPHY", "DYNAMIC_TABLE"), ("GOLD.DIM_MODEL", "DYNAMIC_TABLE"),
                      ("GOLD.DIM_SNAPSHOT", "DYNAMIC_TABLE"), ("GOLD.DIM_UTILITY", "DYNAMIC_TABLE"),
                      ("GOLD.FACT_AGG_MODEL_CITY", "DYNAMIC_TABLE"), ("SHARE_VIEWS.V_EV_REGISTRATION", "VIEW"),
                      ("SHARE_VIEWS.V_REGISTRATION_UTILITY", "VIEW")]
] + [
    ("Shares: EV_DEMO_GOLD_SHARE, _V2", "Listing: EV_DEMO_GOLD_LISTING", "SHARE", "LISTING"),
    ("Shares: EV_DEMO_GOLD_SHARE, _V2", "Listing: EV_DEMO_GOLD_LISTING_V2", "SHARE", "LISTING"),
]
NODE_LAYER = {  # nodes whose layer is not their schema
    "OPS.T_INGEST": "INGEST", "BRONZE.SP_INGEST_SOCRATA": "INGEST", "EV_GCS_ICEBERG_VOL": "EXTERNAL",
    "Marketplace: U.S. Census Block Groups": "EXTERNAL", "SEMANTIC.EV_INSIGHTS_APP": "CONSUME",
    "SHARE_VIEWS": "CONSUME", "Shares: EV_DEMO_GOLD_SHARE, _V2": "CONSUME",
    "Listing: EV_DEMO_GOLD_LISTING": "CONSUME", "Listing: EV_DEMO_GOLD_LISTING_V2": "CONSUME",
    # Charging stations (Openflow CDC) graph
    "BRONZE_AFDC": "BRONZE", "NREL AFDC API": "SOURCE", "OPS.T_LOAD_AFDC_PG": "SOURCE",
    "BRONZE.SP_LOAD_AFDC_TO_PG": "SOURCE", "Postgres EV_PG: afdc.ev_charging_station": "SOURCE",
    "Openflow: EV_AFDC_CDC": "OPENFLOW", "OPS.T_OPENFLOW_WINDOW_ON": "OPENFLOW",
    "OPS.T_OPENFLOW_WINDOW_OFF": "OPENFLOW",
}
KIND_COLOR = {
    "TABLE": "#deebf7", "DYNAMIC_TABLE": "#c6dbef", "ICEBERG": "#9ecae1", "VIEW": "#e5f5e0",
    "SEMANTIC_VIEW": "#fdd0a2", "CORTEX_AGENT": "#fdae6b", "STREAMLIT": "#fcbba1", "SHARE": "#dadaeb",
    "LISTING": "#bcbddc", "STAGE": "#f0f0f0", "STREAM": "#f0f0f0", "TASK": "#f0f0f0", "PROCEDURE": "#f0f0f0",
    "EXTERNAL_VOLUME": "#ffffff", "MARKETPLACE": "#ffffff", "API": "#ffffff", "POSTGRES": "#e7d4e8",
    "OPENFLOW_CONNECTOR": "#c2a5cf",
}
# Charging stations (Openflow CDC): source side is outside Snowflake lineage, so it is declared
CDC_DECLARED_EDGES = [
    ("NREL AFDC API", "BRONZE.SP_LOAD_AFDC_TO_PG", "API", "PROCEDURE"),
    ("OPS.T_LOAD_AFDC_PG", "BRONZE.SP_LOAD_AFDC_TO_PG", "TASK", "PROCEDURE"),
    ("BRONZE.SP_LOAD_AFDC_TO_PG", "Postgres EV_PG: afdc.ev_charging_station", "PROCEDURE", "POSTGRES"),
    ("Postgres EV_PG: afdc.ev_charging_station", "Openflow: EV_AFDC_CDC", "POSTGRES", "OPENFLOW_CONNECTOR"),
    ("OPS.T_OPENFLOW_WINDOW_ON", "Openflow: EV_AFDC_CDC", "TASK", "OPENFLOW_CONNECTOR"),
    ("OPS.T_OPENFLOW_WINDOW_OFF", "Openflow: EV_AFDC_CDC", "TASK", "OPENFLOW_CONNECTOR"),
    ("Openflow: EV_AFDC_CDC", "BRONZE_AFDC.EV_CHARGING_STATION", "OPENFLOW_CONNECTOR", "TABLE"),
    ("SEMANTIC.EV_REGISTRATIONS_SV", "SEMANTIC.EV_ASSISTANT", "SEMANTIC_VIEW", "CORTEX_AGENT"),
    ("SEMANTIC.EV_ASSISTANT", "SEMANTIC.EV_INSIGHTS_APP", "CORTEX_AGENT", "STREAMLIT"),
    ("GOLD.V_CHARGING_COUNTY_SNAPSHOT", "SEMANTIC.EV_INSIGHTS_APP", "VIEW", "STREAMLIT"),
    ("SILVER.EV_CHARGING_STATION", "SEMANTIC.EV_INSIGHTS_APP", "DYNAMIC_TABLE", "STREAMLIT"),
    ("SILVER.EV_STATION_QUARANTINE", "SEMANTIC.EV_INSIGHTS_APP", "DYNAMIC_TABLE", "STREAMLIT"),
]
CDC_CLUSTER_ORDER = ["SOURCE", "OPENFLOW", "BRONZE", "SILVER", "GOLD", "SEMANTIC", "CONSUME"]
# Lineage tab (charging stations view) expander; same list as README "Charging stations: trade-offs"
CDC_TRADE_OFFS = [
    ("Openflow log-based CDC (Postgres WAL -> Bronze)",
     "Inserts, updates and deletes land in Bronze in seconds, without polling or full reloads",
     "Openflow control pool runs 24h; runtime only in the 08-20h window"),
    ("Snowflake Postgres as the source, not API -> Bronze",
     "Simulates a real OLTP system of record; shows Postgres + Openflow in the same account",
     "One more service (EV_PG) to run and pay for"),
    ("Soft deletes (_SNOWFLAKE_DELETED)",
     "Removed stations keep their history in Bronze and Silver (is_active = FALSE)",
     "Gold must filter active rows; tables only grow"),
    ("row_hash without NREL updated_at",
     "NREL bumps updated_at on unchanged rows; hashing it created ~2,800 false updates per load",
     "A change only in updated_at is not replicated"),
    ("Daily 97-99% random sample, seeded by date",
     "Produces real inserts/deletes every day for the demo; same date = same sample",
     "Demo-only behavior; a production load would take the full set"),
    ("Silver DQ quarantine as UNION ALL per rule",
     "LATERAL FLATTEN over the CDC table failed incremental refresh (internal error 300010)",
     "One branch per rule in the DT definition"),
    ("County by geometry (CONTAINS, else NEAREST)",
     "Consistent with the EV map shapes; does not depend on the API's free-text county",
     "8 stations outside every polygon get the nearest county"),
    ("2023 EV snapshots x 2026 stations",
     "Accepted simplification for the demo: no period alignment",
     "EVs per charger mixes two dates"),
    ("Silver as Iceberg on GCS, Gold native",
     "Same open-format decision as the EV pipeline: external engines read Silver",
     "Cross-cloud writes (DATA_LAKE transfer); no Fail-safe on Iceberg"),
]


@st.cache_data(ttl="1h")
def load_lineage_edges() -> pd.DataFrame:
    # Downstream from both Bronze tables + upstream from the agent, deduplicated, OPS excluded
    return conn.query(
        """
        WITH e AS (
          SELECT * FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('EV_DEMO.BRONZE.EV_SOURCE_ROWS', 'TABLE', 'DOWNSTREAM', 5))
          UNION ALL
          SELECT * FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('EV_DEMO.BRONZE.EV_SOURCE_FILES', 'TABLE', 'DOWNSTREAM', 5))
          UNION ALL
          SELECT * FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('EV_DEMO.SEMANTIC.EV_ASSISTANT', 'CORTEX_AGENT', 'UPSTREAM', 5))
        )
        SELECT DISTINCT
               source_object_schema || '.' || source_object_name AS src, source_object_domain AS src_kind,
               target_object_schema || '.' || target_object_name AS tgt, target_object_domain AS tgt_kind
        FROM e
        WHERE source_object_database = 'EV_DEMO' AND target_object_database = 'EV_DEMO'
          AND source_object_schema <> 'OPS' AND target_object_schema <> 'OPS'
          AND src <> tgt
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_cdc_lineage_edges() -> pd.DataFrame:
    # Downstream from the Openflow-owned Bronze table + county shapes into the station dimension
    return conn.query(
        """
        WITH e AS (
          SELECT * FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION', 'TABLE', 'DOWNSTREAM', 5))
          UNION ALL
          SELECT * FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE('EV_DEMO.GOLD.DIM_CHARGING_STATION', 'TABLE', 'UPSTREAM', 1))
        )
        SELECT DISTINCT
               source_object_schema || '.' || source_object_name AS src, source_object_domain AS src_kind,
               target_object_schema || '.' || target_object_name AS tgt, target_object_domain AS tgt_kind
        FROM e
        WHERE source_object_database = 'EV_DEMO' AND target_object_database = 'EV_DEMO'
          AND source_object_schema <> 'OPS' AND target_object_schema <> 'OPS'
          AND src <> tgt
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_lineage_objects() -> pd.DataFrame:
    return conn.query(
        """
        SELECT table_schema || '.' || table_name AS obj, is_iceberg, row_count, last_altered, table_owner, comment
        FROM EV_DEMO.INFORMATION_SCHEMA.TABLES
        WHERE table_schema IN ('BRONZE', 'BRONZE_AFDC', 'SILVER', 'GOLD', 'SHARE_VIEWS')
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_snowsight_base() -> str:
    row = conn.query(
        "SELECT LOWER(CURRENT_ORGANIZATION_NAME()) AS org, LOWER(CURRENT_ACCOUNT_NAME()) AS acct", ttl=0).iloc[0]
    return f"https://app.snowflake.com/{row['ORG']}/{row['ACCT']}/#/data/databases/EV_DEMO/schemas"


def lineage_layer(node: str) -> str:
    return NODE_LAYER.get(node) or NODE_LAYER.get(node.split(".")[0]) or node.split(".")[0]


def lineage_graph(native: pd.DataFrame, objects: pd.DataFrame, declared: list = DECLARED_EDGES) -> tuple:
    # Edge list (source, target, declared?) and node kinds; Iceberg tables get their own color
    iceberg = set(objects.loc[objects["IS_ICEBERG"] == "YES", "OBJ"])
    kinds, edges = {}, []
    for r in native.itertuples(index=False):
        kinds[r.SRC], kinds[r.TGT] = r.SRC_KIND, r.TGT_KIND
        edges.append((r.SRC, r.TGT, False))
    native_pairs = {(a, b) for a, b, _ in edges}
    for a, b, ka, kb in declared:
        kinds.setdefault(a, ka)
        kinds.setdefault(b, kb)
        if (a, b) not in native_pairs:
            edges.append((a, b, True))
    for n in iceberg & kinds.keys():
        kinds[n] = "ICEBERG"
    return edges, kinds


def lineage_related(edges: list, focus: str) -> set:
    # Focus object + everything upstream and downstream of it
    up, down = {}, {}
    for a, b, _ in edges:
        down.setdefault(a, set()).add(b)
        up.setdefault(b, set()).add(a)
    seen = {focus}
    for graph in (up, down):
        stack = [focus]
        while stack:
            for nxt in graph.get(stack.pop(), ()):
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
    return seen


# Three columns for a 16:9 screen: (Landing, Ingestion, Bronze) | (Silver, External) |
# (Gold, Semantic + AI, Consumption). Cluster definition order sets the vertical order inside a
# column; tuned with a renderer (see journal 2026-12-20).
CLUSTER_ORDER = ["BRONZE", "INGEST", "RAW", "SILVER", "EXTERNAL", "GOLD", "SEMANTIC", "CONSUME"]
COLUMN_ANCHORS = {  # rank=same groups (listed top to bottom)
    "col1": ["RAW.EV_LANDING", "RAW.EV_LANDING_FILES_STREAM", "OPS.T_INGEST", "BRONZE.SP_INGEST_SOCRATA",
             "BRONZE.EV_SOURCE_FILES", "BRONZE.EV_SOURCE_ROWS"],
    "gold": ["GOLD.DIM_MODEL", "SEMANTIC.EV_REGISTRATIONS_SV", "SHARE_VIEWS.V_EV_REGISTRATION",
             "SHARE_VIEWS.V_REGISTRATION_UTILITY"],
    "gold+1": ["GOLD.V_FACT_CURRENT", "SEMANTIC.EV_ASSISTANT", "Shares: EV_DEMO_GOLD_SHARE, _V2"],
    "gold+2": ["SEMANTIC.EV_INSIGHTS_APP", "Listing: EV_DEMO_GOLD_LISTING", "Listing: EV_DEMO_GOLD_LISTING_V2"],
}


def lineage_dot(edges: list, kinds: dict, focus: str | None, cluster_order: list | None = None,
                tuned: bool = True) -> str:
    # tuned=False: plain left-to-right flow (CDC graph); the hand-tuned 16:9 layout is for the EV graph
    related = lineage_related(edges, focus) if focus else set(kinds)
    clusters = {}
    for n in kinds:
        clusters.setdefault(lineage_layer(n), []).append(n)
    lines = ["digraph { rankdir=LR; newrank=true; nodesep=0.12; ranksep=0.45; pad=0.1;",
             'node [shape=box, style="rounded,filled", fontname=Helvetica, fontsize=10, height=0.3, margin="0.08,0.03"];',
             "edge [arrowsize=0.6];"]
    corder = cluster_order or CLUSTER_ORDER
    order = sorted(clusters, key=lambda c: corder.index(c) if c in corder else 99)
    for i, layer in enumerate(order):
        label = LINEAGE_LAYERS.get(layer, (9, layer))[1]
        lines.append(f'subgraph cluster_{i} {{ label="{label}"; labeljust=l; style="rounded,dashed"; '
                     'color="#999999"; fontname=Helvetica; fontsize=11; margin=6;')
        for n in sorted(clusters[layer]):
            kind = kinds[n]
            labelled = ("Shares:", "Listing:", "Marketplace:", "Postgres ", "Openflow:", "NREL ")
            short = n.split(".", 1)[1] if "." in n and not n.startswith(labelled) else n
            on = n in related
            fill = KIND_COLOR.get(kind, "#eeeeee") if on else "#f7f7f7"
            font = "#222222" if on else "#bbbbbb"
            border = ', penwidth=2.5, color="#e6550d"' if n == focus else ""
            lines.append(f'"{n}" [label="{short}\\n{kind.lower().replace("_", " ")}", fillcolor="{fill}", '
                         f'fontcolor="{font}"{border}];')
        lines.append("}")
    for a, b, declared in edges:
        on = a in related and b in related
        style = "dashed" if declared else "solid"
        color = ("#6a51a3" if declared else "#555555") if on else "#dddddd"
        la, lb = lineage_layer(a), lineage_layer(b)
        # Edges that must not create columns: External sources, ingestion into Bronze (same column),
        # Gold into Semantic + AI / Consumption (stacked under Gold)
        free = tuned and (la == "EXTERNAL" or (la == "INGEST" and lb == "BRONZE")
                          or (la == "GOLD" and lb in ("SEMANTIC", "CONSUME")))
        lines.append(f'"{a}" -> "{b}" [style={style}, color="{color}"{", constraint=false" if free else ""}];')
    if not tuned:
        lines.append("}")
        return "\n".join(lines)
    for group in COLUMN_ANCHORS.values():
        nodes = [n for n in group if n in kinds]
        if len(nodes) > 1:
            lines.append("{ rank=same; " + " ".join(f'"{n}";' for n in nodes) + " }")
    # External in the Silver column
    if "BRONZE.EV_SOURCE_ROWS" in kinds:
        lines.extend(f'"BRONZE.EV_SOURCE_ROWS" -> "{n}" [style=invis];' for n in clusters.get("EXTERNAL", []))
    # Gold entirely to the right of Silver: its tables start after EV_VEHICLE_UTILITY (Silver spans
    # two ranks; without this Gold shares the second one and is pushed under Silver)
    if "SILVER.EV_VEHICLE_UTILITY" in kinds:
        lines.extend(f'"SILVER.EV_VEHICLE_UTILITY" -> "{n}" [style=invis];'
                     for n in clusters.get("GOLD", []) if kinds[n] == "DYNAMIC_TABLE")
    # Column 3 order (Gold, Semantic + AI, Consumption) comes from edge crossings, not from the
    # cluster order: pull Consumption down from External and the Semantic View up from Silver
    pull = ["SHARE_VIEWS.V_EV_REGISTRATION", "SHARE_VIEWS.V_REGISTRATION_UTILITY", "Shares: EV_DEMO_GOLD_SHARE, _V2"]
    lines.extend(f'"{e}" -> "{c}" [style=invis, constraint=false];'
                 for e in clusters.get("EXTERNAL", []) for c in pull if c in kinds)
    if {"SILVER.EV_VEHICLE", "SEMANTIC.EV_REGISTRATIONS_SV"} <= kinds.keys():
        lines.append('"SILVER.EV_VEHICLE" -> "SEMANTIC.EV_REGISTRATIONS_SV" [style=invis, constraint=false];')
    lines.append("}")
    return "\n".join(lines)


def render_lineage(edges: list, kinds: dict, focus: str | None, cdc: bool = False) -> None:
    dot = lineage_dot(edges, kinds, focus, CDC_CLUSTER_ORDER, tuned=False) if cdc else lineage_dot(edges, kinds, focus)
    st.graphviz_chart(dot, width="stretch")


# ---------- FinOps tab (7): OPS cost views (ACCOUNT_USAGE, up to a few hours of latency) ----------

@st.cache_data(ttl=FINOPS_TTL)
def load_cost_mtd() -> pd.DataFrame:
    return conn.query(
        "SELECT category, guardrail, credits_mtd, usd_mtd, credits_projected, usd_projected "
        "FROM EV_DEMO.OPS.V_COST_MTD ORDER BY credits_mtd DESC", ttl=0)


@st.cache_data(ttl=FINOPS_TTL)
def load_cost_daily() -> pd.DataFrame:
    return conn.query(
        """
        SELECT usage_date,
               CASE WHEN service_type ILIKE 'SNOWFLAKE_COCO%' THEN 'Development (CoCo)'
                    WHEN service_type = 'WAREHOUSE_METERING' THEN 'Warehouse'
                    WHEN service_type = 'SNOWPARK_CONTAINER_SERVICES' THEN 'App containers (Streamlit)'
                    WHEN service_type ILIKE 'CORTEX%' OR service_type IN ('AI_SERVICES', 'SNOWFLAKE_COWORK',
                         'SNOWFLAKE_INTELLIGENCE') THEN 'AI (solution)'
                    ELSE 'Serverless and other' END AS category,
               SUM(credits) AS credits
        FROM EV_DEMO.OPS.V_COST_DAILY
        GROUP BY 1, 2 ORDER BY 1
        """, ttl=0)


@st.cache_data(ttl=FINOPS_TTL)
def load_cost_by_user() -> pd.DataFrame:
    return conn.query(
        "SELECT usage_month, user_group, category, credits, usd FROM EV_DEMO.OPS.V_COST_BY_USER "
        "ORDER BY usage_month DESC, credits DESC", ttl=0)


@st.cache_data(ttl=FINOPS_TTL)
def load_cost_per_load() -> pd.DataFrame:
    return conn.query(
        "SELECT CONVERT_TIMEZONE('America/Sao_Paulo', started_at)::TIMESTAMP_NTZ AS started_at_brt, status, "
        "files_loaded, bronze_rows, warehouse_credits, dmf_credits, total_credits, usd "
        "FROM EV_DEMO.OPS.V_COST_PER_LOAD ORDER BY started_at DESC", ttl=0)


@st.cache_data(ttl=FINOPS_TTL)
def load_guardrails() -> pd.DataFrame:
    # Owner's rights procedure (sql/14): reads monitor/quota/budget/agent/app configuration.
    # CALL results cannot be fetched with conn.query (fetch_pandas_all): collect the rows instead
    rows = conn.session().sql("CALL EV_DEMO.OPS.SP_FINOPS_GUARDRAILS()").collect()
    return pd.DataFrame([r.as_dict() for r in rows])


@st.cache_data(ttl=FINOPS_TTL)
def load_cost_ai() -> pd.DataFrame:
    return conn.query(
        "SELECT item, SUM(requests) AS requests, SUM(tokens) AS tokens, SUM(credits) AS credits, SUM(usd) AS usd "
        "FROM EV_DEMO.OPS.V_COST_CORTEX_AI GROUP BY 1 ORDER BY credits DESC", ttl=0)


@st.cache_data(ttl=FINOPS_TTL)
def load_storage() -> pd.DataFrame:
    return conn.query(
        "SELECT layer, external_iceberg, tables, rows_, mb FROM EV_DEMO.OPS.V_STORAGE_BY_LAYER ORDER BY mb DESC", ttl=0)


@st.cache_data(ttl=FINOPS_TTL)
def load_transfer() -> pd.DataFrame:
    return conn.query(
        "SELECT transfer_type, route, SUM(mb_transferred) AS mb FROM EV_DEMO.OPS.V_COST_TRANSFER "
        "GROUP BY 1, 2 ORDER BY mb DESC", ttl=0)



# ---------- Data quality tab (6): evidence per PDF dimension ----------

@st.cache_data(ttl="10m")
def load_schema_files() -> pd.DataFrame:
    # schema_hash = MD5 of business (fieldName, type) pairs, computed at ingestion
    return conn.query(
        """
        WITH f AS (
          SELECT snapshot_date, file_name, schema_hash, ARRAY_SIZE(columns_meta) AS columns_,
                 LAG(schema_hash) OVER (ORDER BY snapshot_date) AS prev_hash
          FROM EV_DEMO.BRONZE.EV_SOURCE_FILES)
        SELECT snapshot_date, SPLIT_PART(file_name, '/', -1) AS file_name, columns_ AS source_columns, schema_hash,
               CASE WHEN prev_hash IS NULL THEN 'BASELINE' WHEN prev_hash = schema_hash THEN 'SAME'
                    ELSE 'CHANGED' END AS vs_previous_file
        FROM f ORDER BY snapshot_date DESC
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_schema_diff() -> pd.DataFrame:
    # Column-level diff: latest file vs the one before it (from columns_meta)
    return conn.query(
        """
        WITH ranked AS (
          SELECT load_id, ROW_NUMBER() OVER (ORDER BY snapshot_date DESC) AS rn FROM EV_DEMO.BRONZE.EV_SOURCE_FILES),
        cols AS (
          SELECT r.rn, c.value:fieldName::STRING AS field_name, c.value:dataTypeName::STRING AS data_type
          FROM ranked r JOIN EV_DEMO.BRONZE.EV_SOURCE_FILES f ON f.load_id = r.load_id,
               LATERAL FLATTEN(f.columns_meta) c
          WHERE r.rn <= 2)
        SELECT COALESCE(cur.field_name, prev.field_name) AS field_name,
               prev.data_type AS previous_type, cur.data_type AS current_type,
               CASE WHEN prev.field_name IS NULL THEN 'ADDED' WHEN cur.field_name IS NULL THEN 'REMOVED'
                    WHEN prev.data_type <> cur.data_type THEN 'TYPE_CHANGED' ELSE 'SAME' END AS change
        FROM (SELECT * FROM cols WHERE rn = 1) cur
        FULL OUTER JOIN (SELECT * FROM cols WHERE rn = 2) prev ON cur.field_name = prev.field_name
        ORDER BY IFF(change = 'SAME', 1, 0), field_name
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_expected_fields() -> pd.DataFrame:
    # The 17 business fields read by SILVER.EV_VEHICLE (sql/03_silver.sql) vs the latest file
    return conn.query(
        """
        WITH expected AS (
          SELECT value::STRING AS field_name FROM TABLE(FLATTEN(ARRAY_CONSTRUCT(
            'vin_1_10', 'county', 'city', 'state', 'zip_code', 'model_year', 'make', 'model', 'ev_type',
            'cafv_type', 'electric_range', 'base_msrp', 'legislative_district', 'dol_vehicle_id',
            'geocoded_column', 'electric_utility', '_2020_census_tract')))),
        latest AS (
          SELECT c.value:fieldName::STRING AS field_name, c.value:dataTypeName::STRING AS data_type
          FROM (SELECT columns_meta FROM EV_DEMO.BRONZE.EV_SOURCE_FILES ORDER BY snapshot_date DESC LIMIT 1) f,
               LATERAL FLATTEN(f.columns_meta) c)
        SELECT e.field_name, l.data_type, IFF(l.field_name IS NULL, 'MISSING', 'PRESENT') AS status
        FROM expected e LEFT JOIN latest l USING (field_name) ORDER BY status, e.field_name
        """, ttl=0)


@st.cache_data(ttl="1h")
def load_rules() -> pd.DataFrame:
    return conn.query(
        "SELECT rule_code, severity, dq_dimension, description FROM EV_DEMO.GOVERNANCE.DQ_RULES ORDER BY dq_dimension, severity, rule_code", ttl=0)


@st.cache_data(ttl="10m")
def load_orphans() -> pd.DataFrame:
    # Live referential-integrity check (dbt relationships tests only run at build time)
    return conn.query(
        """
        SELECT 'FACT_EV_REGISTRATION' AS table_name, 'model_key -> DIM_MODEL' AS relationship,
               COUNT(*) AS rows_checked, COUNT_IF(d.model_key IS NULL) AS orphans
        FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION f LEFT JOIN EV_DEMO.GOLD.DIM_MODEL d ON f.model_key = d.model_key
        UNION ALL
        SELECT 'FACT_EV_REGISTRATION', 'geo_key -> DIM_GEOGRAPHY', COUNT(*), COUNT_IF(d.geo_key IS NULL)
        FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION f LEFT JOIN EV_DEMO.GOLD.DIM_GEOGRAPHY d ON f.geo_key = d.geo_key
        UNION ALL
        SELECT 'FACT_EV_REGISTRATION', 'snapshot_date -> DIM_SNAPSHOT', COUNT(*), COUNT_IF(d.snapshot_date IS NULL)
        FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION f LEFT JOIN EV_DEMO.GOLD.DIM_SNAPSHOT d ON f.snapshot_date = d.snapshot_date
        UNION ALL
        SELECT 'BRIDGE_REGISTRATION_UTILITY', 'utility_key -> DIM_UTILITY', COUNT(*), COUNT_IF(d.utility_key IS NULL)
        FROM EV_DEMO.GOLD.BRIDGE_REGISTRATION_UTILITY b LEFT JOIN EV_DEMO.GOLD.DIM_UTILITY d ON b.utility_key = d.utility_key
        UNION ALL
        SELECT 'FACT_AGG_MODEL_CITY', 'model_key -> DIM_MODEL', COUNT(*), COUNT_IF(d.model_key IS NULL)
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a LEFT JOIN EV_DEMO.GOLD.DIM_MODEL d ON a.model_key = d.model_key
        UNION ALL
        SELECT 'FACT_AGG_MODEL_CITY', 'city_key -> V_DIM_CITY', COUNT(*), COUNT_IF(d.city_key IS NULL)
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a LEFT JOIN EV_DEMO.GOLD.V_DIM_CITY d ON a.city_key = d.city_key
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_lineage() -> pd.DataFrame:
    # Row trail per source file (load_id) through every layer
    return conn.query(
        """
        WITH b AS (SELECT load_id, COUNT(*) AS bronze_rows FROM EV_DEMO.BRONZE.EV_SOURCE_ROWS GROUP BY 1),
        s AS (SELECT load_id, COUNT(*) AS silver_rows FROM EV_DEMO.SILVER.EV_VEHICLE GROUP BY 1),
        q AS (SELECT load_id, COUNT(DISTINCT row_num) AS flagged_rows,
                     COUNT(DISTINCT IFF(excluded_from_silver, row_num, NULL)) AS excluded_rows
              FROM EV_DEMO.SILVER.EV_QUARANTINE GROUP BY 1),
        g AS (SELECT load_id, COUNT(*) AS gold_fact_rows FROM EV_DEMO.GOLD.FACT_EV_REGISTRATION GROUP BY 1)
        SELECT f.snapshot_date, SPLIT_PART(f.file_name, '/', -1) AS file_name, f.load_id, f.file_rows,
               b.bronze_rows, COALESCE(q.excluded_rows, 0) AS excluded_rows, s.silver_rows, g.gold_fact_rows,
               COALESCE(q.flagged_rows, 0) AS flagged_rows,
               f.file_rows = b.bronze_rows AND b.bronze_rows = s.silver_rows + COALESCE(q.excluded_rows, 0)
                 AND s.silver_rows = g.gold_fact_rows AS lineage_ok,
               CONVERT_TIMEZONE('America/Sao_Paulo', f.loaded_at)::TIMESTAMP_NTZ AS loaded_at_brt,
               DATEDIFF(day, f.loaded_at, CURRENT_TIMESTAMP()) AS days_since_load
        FROM EV_DEMO.BRONZE.EV_SOURCE_FILES f
        LEFT JOIN b USING (load_id) LEFT JOIN s USING (load_id) LEFT JOIN q USING (load_id) LEFT JOIN g USING (load_id)
        ORDER BY f.snapshot_date DESC
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_landing_events() -> pd.DataFrame:
    return conn.query(
        """
        SELECT CONVERT_TIMEZONE('America/Sao_Paulo', consumed_at)::TIMESTAMP_NTZ AS consumed_at_brt,
               action, SPLIT_PART(relative_path, '/', -1) AS file_name, ROUND(size / 1e6, 1) AS size_mb,
               graph_run_group_id
        FROM EV_DEMO.OPS.LANDING_EVENTS ORDER BY consumed_at DESC LIMIT 10
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_alert_history() -> pd.DataFrame:
    return conn.query(
        """
        SELECT CONVERT_TIMEZONE('America/Sao_Paulo', scheduled_time)::TIMESTAMP_NTZ AS scheduled_brt,
               state, sql_error_message
        FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.ALERT_HISTORY(
          SCHEDULED_TIME_RANGE_START => DATEADD(day, -6, CURRENT_TIMESTAMP()), RESULT_LIMIT => 1000))
        WHERE name = 'ALERT_EV_PIPELINE' AND state <> 'SCHEDULED'
        ORDER BY scheduled_time DESC
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_issues() -> pd.DataFrame:
    return conn.query(
        """
        SELECT CONVERT_TIMEZONE('America/Sao_Paulo', detected_at)::TIMESTAMP_NTZ AS detected_brt,
               source, object_name, detail
        FROM EV_DEMO.OPS.V_PIPELINE_ISSUES ORDER BY detected_at DESC
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_dq_history() -> pd.DataFrame:
    # Every stored expectation measurement (V_DQ_RESULTS keeps only the latest)
    return conn.query(
        """
        SELECT CONVERT_TIMEZONE('America/Sao_Paulo', measurement_time)::TIMESTAMP_NTZ AS measured_brt,
               table_schema || '.' || table_name AS table_name, expectation_name, value,
               IFF(expectation_violated, 'FAIL', 'PASS') AS status
        FROM SNOWFLAKE.LOCAL.DATA_QUALITY_MONITORING_EXPECTATION_STATUS
        WHERE table_database = 'EV_DEMO'
        ORDER BY measurement_time DESC
        """, ttl=0)


# ---------- Live demo controls (tab 2): March/2023 load and reset ----------
# Writes go through owner's-rights procedures in sql/09_demo_controls.sql; the app only
# issues the REMOVE of the landing file, which procedures cannot run.

@st.cache_data(ttl="1h")
def load_task_graph_url() -> str:
    # Snowsight page of the root task (Graph tab); org/account from the session, so it works in any account
    row = conn.query(
        "SELECT LOWER(CURRENT_ORGANIZATION_NAME()) AS org, LOWER(CURRENT_ACCOUNT_NAME()) AS acct", ttl=0).iloc[0]
    return (f"https://app.snowflake.com/{row['ORG']}/{row['ACCT']}"
            "/#/data/databases/EV_DEMO/schemas/OPS/task/T_INGEST/graph")


def load_demo_state() -> dict:
    # Not cached: drives which button is shown and the progress poll
    state = conn.query(
        """
        SELECT s.march_in_landing, s.march_in_bronze, s.march_in_gold,
               (SELECT COUNT(*) FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.CURRENT_TASK_GRAPHS(
                    ROOT_TASK_NAME => 'T_INGEST'))
                 WHERE database_name = 'EV_DEMO' AND state = 'EXECUTING') > 0 AS dag_running,
               s.last_load_at
        FROM EV_DEMO.OPS.V_DEMO_STATE s
        """,
        ttl=0,
    ).iloc[0]
    last_run = conn.query(
        """
        SELECT status, files_loaded, gold_fact_rows, started_at,
               DATEDIFF(second, started_at, finished_at) AS duration_s
        FROM EV_DEMO.OPS.PIPELINE_RUNS ORDER BY started_at DESC LIMIT 1
        """,
        ttl=0,
    )
    return {**state.to_dict(), "last_run": last_run.iloc[0].to_dict() if len(last_run) else None}


def demo_load() -> None:
    res = conn.session().sql("CALL EV_DEMO.OPS.SP_DEMO_LOAD_MARCH()").collect()[0][0]
    st.session_state["demo_msg"] = ("load", res)
    clear_data_caches()


def demo_reset() -> None:
    session = conn.session()
    session.sql(
        "REMOVE @EV_DEMO.RAW.EV_LANDING/ev_population/ElectricVehiclePopulationData_2023-03.json"
    ).collect()
    res = session.sql("CALL EV_DEMO.OPS.SP_DEMO_RESET_MARCH()").collect()[0][0]
    st.session_state["demo_msg"] = ("reset", res)
    clear_data_caches()


def demo_phase(s: dict) -> str:
    if s["DAG_RUNNING"] or (s["MARCH_IN_LANDING"] and not s["MARCH_IN_GOLD"]):
        return "loading"
    if s["MARCH_IN_LANDING"] or s["MARCH_IN_BRONZE"] or s["MARCH_IN_GOLD"]:
        return "loaded"
    return "idle"


# Live graph of the Task DAG run started by the last "Load March 2023" click.
# INFORMATION_SCHEMA.TASK_HISTORY is near real time (ACCOUNT_USAGE lags up to 45 min).
DAG_EDGES = [("T_INGEST", "T_REFRESH_SILVER"), ("T_INGEST", "T_REFRESH_GOLD"),
             ("T_REFRESH_SILVER", "T_FINALIZE"), ("T_REFRESH_GOLD", "T_FINALIZE")]
DAG_TASKS = ["T_INGEST", "T_REFRESH_SILVER", "T_REFRESH_GOLD", "T_FINALIZE"]
TASK_STYLE = {  # state -> (fill, label)
    "WAITING": ("#eeeeee", "waiting"), "SCHEDULED": ("#deebf7", "scheduled"),
    "EXECUTING": ("#fdd49e", "running"), "SUCCEEDED": ("#c7e9c0", "succeeded"),
    "FAILED": ("#fcbba1", "failed"), "CANCELLED": ("#fcbba1", "cancelled"), "SKIPPED": ("#eeeeee", "skipped"),
}


def load_dag_run() -> pd.DataFrame:
    # Not cached: polled while the load runs. Tasks of the first real (not SKIPPED) graph run
    # after the last load click; later SKIPPED root runs (stream empty) are ignored
    return conn.query(
        """
        WITH h AS (
          SELECT graph_run_group_id, name, state, scheduled_time, query_start_time, completed_time, error_message
          FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.TASK_HISTORY(
                 SCHEDULED_TIME_RANGE_START => DATEADD('hour', -6, CURRENT_TIMESTAMP()), RESULT_LIMIT => 200))
          WHERE database_name = 'EV_DEMO' AND schema_name = 'OPS'
            AND scheduled_time >= (SELECT MAX(started_at) FROM EV_DEMO.OPS.DEMO_ACTIONS WHERE action = 'LOAD_MARCH')
        ),
        g AS (
          SELECT graph_run_group_id FROM h
          WHERE name = 'T_INGEST' AND state <> 'SKIPPED'
          ORDER BY scheduled_time LIMIT 1
        )
        SELECT name, state, scheduled_time, query_start_time, completed_time, error_message,
               DATEDIFF('second', COALESCE(query_start_time, scheduled_time),
                        COALESCE(completed_time, CURRENT_TIMESTAMP())) AS seconds
        FROM h
        WHERE graph_run_group_id = (SELECT graph_run_group_id FROM g)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY name ORDER BY scheduled_time DESC) = 1
        """, ttl=0)


def render_dag_run(run: pd.DataFrame) -> None:
    by_task = {r["NAME"]: r for _, r in run.iterrows()}
    nodes = []
    for t in DAG_TASKS:
        r = by_task.get(t)
        state = r["STATE"] if r is not None else "WAITING"
        fill, label = TASK_STYLE.get(state, ("#eeeeee", state.lower()))
        secs = f"\\n{int(r['SECONDS'])} s" if r is not None and pd.notna(r["SECONDS"]) else ""
        nodes.append(f'"{t}" [label="{t}\\n{label}{secs}", fillcolor="{fill}"];')
    edges = [f'"{a}" -> "{b}";' for a, b in DAG_EDGES]
    st.graphviz_chart(
        "digraph { rankdir=LR; node [shape=box, style=\"rounded,filled\", fontname=Helvetica, fontsize=11]; "
        + " ".join(nodes + edges) + " }",
        width="stretch",
    )
    failed = run[run["STATE"] == "FAILED"]
    for _, r in failed.iterrows():
        st.error(f"{r['NAME']}: {r['ERROR_MESSAGE']}", icon=":material/error:")


def demo_controls() -> None:
    s = load_demo_state()
    phase = demo_phase(s)
    with st.container(border=True):
        st.markdown("**Live demo: monthly load of March/2023**")
        if phase == "idle":
            st.caption("Copies the March file into the landing stage and runs the production Task DAG now.")
            with st.popover("Load March 2023", icon=":material/upload:"):
                st.write("Start the live load? Bronze -> Silver -> Gold, incremental refresh, reconciliation.")
                st.button("Confirm load", type="primary", on_click=demo_load, key="confirm_load")
        elif phase == "loading":
            # Markdown link opens in a new browser tab
            st.info("Load in progress: file landed, Task DAG running (ingest -> refresh -> finalizer)... "
                    f"[Open the task graph in Snowsight]({load_task_graph_url()})",
                    icon=":material/hourglass_top:")
            poll_load()
        else:
            run = s["last_run"]
            if run:
                st.success(
                    f"March loaded. Last DAG run: {run['STATUS']} in {run['DURATION_S']} s, "
                    f"{int(run['GOLD_FACT_ROWS']):,} rows reconciled.",
                    icon=":material/check_circle:",
                )
            with st.expander("Task graph of the last load"):
                render_dag_run(load_dag_run())
            with st.popover("Reset demo (remove March)", icon=":material/restart_alt:"):
                st.write("Remove snapshot 2023-03 from landing and Bronze and refresh Silver/Gold (incremental)?")
                st.button("Confirm reset", type="primary", on_click=demo_reset, key="confirm_reset")
        msg = st.session_state.pop("demo_msg", None)
        if msg:
            kind, res = msg
            st.caption(f"{kind} result: {res}")


@st.fragment(run_every=5)
def poll_load() -> None:
    # Re-checks every 5 s while loading (live task graph); reruns the whole app once the DAG finished
    s = load_demo_state()
    if demo_phase(s) != "loading":
        clear_data_caches()
        st.rerun(scope="app")
    run = load_dag_run()
    if run.empty:
        st.caption("File landed: waiting for the stream to trigger the Task DAG...")
    render_dag_run(run)
    st.caption(f"Checked at {pd.Timestamp.now(tz=BRT):%H:%M:%S} (BRT)")


def load_data_version() -> str:
    # Not cached: change token of the Gold tables and the run log. SYSTEM$LAST_CHANGE_COMMIT_TIME is
    # answered by cloud services (no warehouse), so polling it does not keep the warehouse running.
    row = conn.query(
        """
        SELECT SYSTEM$LAST_CHANGE_COMMIT_TIME('EV_DEMO.GOLD.DIM_SNAPSHOT') || '|' ||
               SYSTEM$LAST_CHANGE_COMMIT_TIME('EV_DEMO.GOLD.FACT_EV_REGISTRATION') || '|' ||
               SYSTEM$LAST_CHANGE_COMMIT_TIME('EV_DEMO.GOLD.FACT_AGG_MODEL_CITY') || '|' ||
               SYSTEM$LAST_CHANGE_COMMIT_TIME('EV_DEMO.OPS.PIPELINE_RUNS') || '|' ||
               SYSTEM$LAST_CHANGE_COMMIT_TIME('EV_DEMO.GOLD.FACT_CHARGING_COUNTY') || '|' ||
               SYSTEM$LAST_CHANGE_COMMIT_TIME('EV_DEMO.SILVER.EV_CHARGING_STATION') || '|' ||
               SYSTEM$LAST_CHANGE_COMMIT_TIME('EV_DEMO.OPS.AFDC_LOAD_RUNS') AS v
        """,
        ttl=0,
    )
    return str(row.iloc[0, 0])


@st.fragment(run_every="60s")
def watch_data_version() -> None:
    # Auto refresh for loads made outside the app (stage upload, task, SQL CALL): when Gold or the
    # run log changed since this session last rendered, clear tabs 1-6 caches and rerun the app.
    try:
        v = load_data_version()
    except Exception:  # noqa: BLE001 - a failed check must not break the page; retry next minute
        return
    seen = st.session_state.get("data_version")
    st.session_state["data_version"] = v
    if seen is not None and v != seen:
        clear_data_caches()
        st.rerun(scope="app")


# ---------- Charging stations CDC (AFDC -> Postgres -> Openflow -> Bronze -> Silver -> Gold): tabs 5 and 6 ----------

@st.cache_data(ttl="10m")
def load_afdc_runs() -> pd.DataFrame:
    # Source side (Snowflake log of each AFDC -> Postgres load) + arrival of the same load in Bronze
    # (Postgres afdc.load_log replicated by Openflow): latency = Bronze insert time - Postgres run time
    return conn.query(
        """
        SELECT CONVERT_TIMEZONE('America/Sao_Paulo', r.run_at)::TIMESTAMP_NTZ AS run_at_brt,
               r.load_date, r.status, r.stations_read, r.kept, r.inserted, r.updated, r.deleted, r.pg_rows,
               DATEDIFF('second', CONVERT_TIMEZONE('UTC', l.run_at)::TIMESTAMP_NTZ, l._snowflake_inserted_at)
                 AS replication_s
        FROM EV_DEMO.OPS.AFDC_LOAD_RUNS r
        LEFT JOIN EV_DEMO.BRONZE_AFDC.LOAD_LOG l
          ON l.load_date = r.load_date AND ABS(DATEDIFF('second', l.run_at, r.run_at)) < 60
        -- Two loads seconds apart on the same date: keep the closest log row for each run
        QUALIFY ROW_NUMBER() OVER (PARTITION BY r.run_at ORDER BY ABS(DATEDIFF('millisecond', l.run_at, r.run_at))) = 1
        ORDER BY r.run_at DESC LIMIT 30
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_station_changes() -> pd.DataFrame:
    # Latest CDC events seen in Silver: new stations (cdc_inserted_at) and soft deletes (removed_at)
    return conn.query(
        """
        SELECT IFF(is_active, 'INSERT', 'DELETE') AS change,
               CONVERT_TIMEZONE('UTC', 'America/Sao_Paulo', COALESCE(removed_at, cdc_inserted_at))::TIMESTAMP_NTZ
                 AS applied_brt,
               station_id, station_name, ev_network, city, total_ports, charger_class
        FROM EV_DEMO.SILVER.EV_CHARGING_STATION
        WHERE COALESCE(removed_at, cdc_inserted_at) >= DATEADD('day', -2, CURRENT_TIMESTAMP())
        ORDER BY applied_brt DESC LIMIT 200
        """, ttl=0)


@st.cache_data(ttl="10m")
def load_station_quarantine() -> pd.DataFrame:
    return conn.query(
        """
        SELECT q.rule_code, q.severity, r.description, COUNT(*) AS stations
        FROM EV_DEMO.SILVER.EV_STATION_QUARANTINE q
        LEFT JOIN EV_DEMO.GOVERNANCE.DQ_RULES r USING (rule_code)
        GROUP BY 1, 2, 3 ORDER BY 2, 4 DESC
        """, ttl=0)


def load_cdc_state() -> dict:
    # Not cached: drives the live flow, the buttons and the progress poll
    counts = conn.query(
        """
        SELECT (SELECT pg_rows FROM EV_DEMO.OPS.AFDC_LOAD_RUNS ORDER BY run_at DESC LIMIT 1) AS pg_rows,
               (SELECT COUNT_IF(NOT _snowflake_deleted) FROM EV_DEMO.BRONZE_AFDC.EV_CHARGING_STATION) AS bronze,
               (SELECT COUNT_IF(is_active) FROM EV_DEMO.SILVER.EV_CHARGING_STATION) AS silver,
               (SELECT COUNT(*) FROM EV_DEMO.GOLD.DIM_CHARGING_STATION) AS gold,
               (SELECT MAX(started_at) FROM EV_DEMO.OPS.DEMO_ACTIONS
                 WHERE action LIKE 'AFDC_%' AND status = 'OK') AS last_action_at,
               (SELECT MAX(IFF(key = 'openflow_window_start', value, NULL)) FROM EV_DEMO.OPS.DEPLOY_CONFIG) AS w_start,
               (SELECT MAX(IFF(key = 'openflow_window_end', value, NULL)) FROM EV_DEMO.OPS.DEPLOY_CONFIG) AS w_end,
               (SELECT MAX(IFF(key = 'openflow_window_enabled', value, NULL)) FROM EV_DEMO.OPS.DEPLOY_CONFIG) AS w_on,
               HOUR(CONVERT_TIMEZONE('America/Sao_Paulo', CURRENT_TIMESTAMP())) AS hour_brt
        """, ttl=0).iloc[0].to_dict()
    refresh = conn.query(
        """
        SELECT name, MAX_BY(state, refresh_start_time) AS state,
               CONVERT_TIMEZONE('America/Sao_Paulo', MAX(refresh_end_time))::TIMESTAMP_NTZ AS last_refresh_brt
        FROM TABLE(EV_DEMO.INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY(RESULT_LIMIT => 500))
        WHERE name IN ('EV_CHARGING_STATION', 'DIM_CHARGING_STATION', 'FACT_CHARGING_COUNTY')
        GROUP BY name
        """, ttl=0)
    try:
        status = conn.session().sql("CALL EV_DEMO.OPS.SP_OPENFLOW_STATUS()").collect()[0][0]
    except Exception:  # noqa: BLE001 - shown as unknown in the flow
        status = ""
    parts = dict(p.split("=", 1) for p in status.split("; ") if "=" in p)
    w_on = str(counts["W_ON"]).lower() == "true"
    in_window = (not w_on) or (int(counts["W_START"]) <= int(counts["HOUR_BRT"]) < int(counts["W_END"]))
    return {**counts, "RUNTIME": parts.get("runtime", "?"), "CONNECTOR": parts.get("connector", "?"),
            "PG_STATE": parts.get("postgres", "?"), "IN_WINDOW": in_window,
            "REFRESH": {r["NAME"]: r for _, r in refresh.iterrows()}}


def cdc_flow_dot(s: dict) -> str:
    def color(ok):
        return "#c7e9c0" if ok else "#fcbba1"
    synced = s["BRONZE"] == s["PG_ROWS"]
    ref = s["REFRESH"]

    def dt(name):
        r = ref.get(name)
        return (r["STATE"] if r is not None else "?"), (f"{r['LAST_REFRESH_BRT']:%H:%M}" if r is not None else "-")
    sil_state, sil_t = dt("EV_CHARGING_STATION")
    gold_state, gold_t = dt("DIM_CHARGING_STATION")
    nodes = [
        ("API", "AFDC API\n(NREL)", True),
        ("TASK", "T_LOAD_AFDC_PG\ndaily 06:00 PST", True),
        ("PG", f"Postgres EV_PG\n{s['PG_STATE']}\n{int(s['PG_ROWS']):,} stations", s["PG_STATE"] == "READY"),
        ("OF", f"Openflow CDC\nruntime {s['RUNTIME']}\nconnector {s['CONNECTOR']}",
         s["RUNTIME"] == "ACTIVE" and s["CONNECTOR"] == "RUNNING"),
        ("BR", f"BRONZE_AFDC\n{int(s['BRONZE']):,} active", synced),
        ("SI", f"SILVER\n{int(s['SILVER']):,} active\n{sil_state} {sil_t}", s["SILVER"] == s["BRONZE"]),
        ("GO", f"GOLD\n{int(s['GOLD']):,} stations\n{gold_state} {gold_t}", s["GOLD"] == s["SILVER"]),
    ]
    body = " ".join(f'"{k}" [label="{lbl}", fillcolor="{color(ok)}"];' for k, lbl, ok in nodes)
    edges = ' "API" -> "TASK" -> "PG" -> "OF" -> "BR" -> "SI" -> "GO";'
    return ("digraph { rankdir=LR; node [shape=box, style=\"rounded,filled\", fontname=Helvetica, fontsize=10]; "
            + body + edges + " }")


PIPELINES = ["EV registrations (batch)", "Charging stations (Openflow CDC)"]


def pipeline_selector(key: str) -> bool:
    # True = charging stations (CDC) view; same choice as in the Lineage tab
    choice = st.segmented_control("Pipeline", PIPELINES, default=PIPELINES[0], key=key) or PIPELINES[0]
    return choice == PIPELINES[1]


def cdc_state_or_none():
    try:
        return load_cdc_state()
    except Exception as exc:  # noqa: BLE001 - optional layer (steps 15-19)
        st.info(f"Charging stations CDC is not deployed in this account ({exc}).", icon=":material/info:")
        return None


def afdc_change(mode: str) -> None:
    res = conn.session().sql(f"CALL EV_DEMO.OPS.SP_DEMO_AFDC_CHANGE('{mode}')").collect()[0][0]
    st.session_state["afdc_msg"] = (mode, res)
    clear_data_caches()


@st.fragment(run_every=10)
def poll_cdc() -> None:
    # While a simulated change travels: Postgres -> Bronze (~1 min) -> Silver -> Gold (<= 15 min)
    s = load_cdc_state()
    cols = st.columns(4)
    for c, (label, key) in zip(cols, [("Postgres", "PG_ROWS"), ("Bronze", "BRONZE"), ("Silver", "SILVER"),
                                      ("Gold", "GOLD")]):
        ok = s[key] == s["PG_ROWS"]
        c.metric(label, f"{int(s[key]):,}", "in sync" if ok else "waiting", delta_color="normal" if ok else "off")
    st.caption(f"Checked at {pd.Timestamp.now(tz=BRT):%H:%M:%S} (BRT). Bronze in ~1 min; Silver/Gold refresh "
               "every 15 min (Dynamic Tables).")
    if s["BRONZE"] == s["SILVER"] == s["GOLD"] == s["PG_ROWS"]:
        st.session_state.pop("afdc_in_flight", None)
        clear_data_caches()
        st.rerun(scope="app")


# ---------- Ask tab: conversational analytics with the Cortex Agent ----------
# SEMANTIC.EV_ASSISTANT = Cortex Analyst over SEMANTIC.EV_REGISTRATIONS_SV + data_to_chart.
# Called with SNOWFLAKE.CORTEX.DATA_AGENT_RUN; the whole conversation is sent on every turn
# (multi-turn: follow-ups such as "and in Snohomish?" keep the context).

@st.cache_data(ttl="1h")
def load_onboarding_questions() -> list:
    # Onboarding questions live in the Semantic View (single source for SI and this app).
    # DESCRIBE results cannot be fetched as pandas, so read the rows through Snowpark.
    rows = conn.session().sql("DESCRIBE SEMANTIC VIEW EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV").collect()
    vqr = [r.as_dict() for r in rows if r["object_kind"] == "AI_VERIFIED_QUERY"]
    onboarding = {r["object_name"] for r in vqr if r["property"] == "ONBOARDING_QUESTION" and r["property_value"] == "TRUE"}
    return [r["property_value"] for r in vqr if r["property"] == "QUESTION" and r["object_name"] in onboarding]


def call_agent(history: list) -> dict:
    messages = [
        {"role": m["role"], "content": [{"type": "text", "text": m["text"]}]}
        for m in history if m.get("text")
    ]
    raw = conn.session().sql(
        "SELECT SNOWFLAKE.CORTEX.DATA_AGENT_RUN('EV_DEMO.SEMANTIC.EV_ASSISTANT', ?)",
        params=[json.dumps({"messages": messages})],
    ).collect()[0][0]
    return parse_agent_response(json.loads(raw))


def parse_agent_response(resp: dict) -> dict:
    out = {"role": "assistant", "text": "", "table": None, "chart": None, "sql": None,
           "verified_query": None, "suggestions": []}
    for item in resp.get("content", []):
        kind = item.get("type")
        if kind == "text":
            out["text"] += item["text"]
        elif kind == "table":
            rs = item["table"]["result_set"]
            cols = [c["name"] for c in rs["resultSetMetaData"]["rowType"]]
            table = pd.DataFrame(rs["data"], columns=cols)
            for c in table.columns:  # values arrive as strings
                converted = pd.to_numeric(table[c], errors="coerce")
                if converted.notna().sum() == table[c].notna().sum():
                    table[c] = converted
            out["table"] = table
        elif kind == "chart":
            out["chart"] = json.loads(item["chart"]["chart_spec"])
        elif kind == "tool_result" and item["tool_result"].get("type") == "system_execute_sql":
            for part in item["tool_result"].get("content", []):
                result = part.get("json", {})
                out["sql"] = result.get("sql", out["sql"])
                out["verified_query"] = result.get("verified_query_used") or out["verified_query"]
        elif kind == "suggested_queries":
            out["suggestions"] = [q["query"] for q in item["suggested_queries"]]
    return out


def render_message(msg: dict, idx: int) -> None:
    with st.chat_message(msg["role"]):
        st.markdown(msg["text"] or "_(no text)_")
        if msg.get("chart"):
            st.vega_lite_chart(msg["chart"], key=f"chart_{idx}")
        if msg.get("table") is not None:
            st.dataframe(msg["table"], hide_index=True, width="stretch", key=f"table_{idx}")
        if msg.get("sql"):
            label = "SQL generated by Cortex Analyst"
            if msg.get("verified_query"):
                label += " (verified query)"
            with st.expander(label):
                st.code(msg["sql"], language="sql")


def queue_question(question: str) -> None:
    st.session_state["pending_question"] = question


def new_conversation() -> None:
    st.session_state["chat"] = []


def ask_tab() -> None:
    st.session_state.setdefault("chat", [])
    top_l, top_r = st.columns([4, 1])
    top_l.markdown("**Ask the EV Insights Assistant** - natural language over the Gold layer "
                   "(Cortex Agent + Cortex Analyst + Semantic View).")
    top_r.button("New conversation", icon=":material/add_comment:", on_click=new_conversation, key="new_chat")

    history = st.session_state["chat"]
    if not history:
        st.caption("Try one of these questions:")
        for i, q in enumerate(load_onboarding_questions()):
            st.button(q, key=f"onboarding_{i}", on_click=queue_question, args=(q,))
    for i, msg in enumerate(history):
        render_message(msg, i)
    if history and history[-1].get("suggestions"):
        st.caption("Follow-up suggestions:")
        for i, q in enumerate(history[-1]["suggestions"]):
            st.button(q, key=f"followup_{len(history)}_{i}", on_click=queue_question, args=(q,))

    question = st.chat_input("Ask about EV registrations (English or Portuguese)...", key="ask_input")
    question = question or st.session_state.pop("pending_question", None)
    if question:
        history.append({"role": "user", "text": question})
        render_message(history[-1], len(history) - 1)
        with st.spinner("Thinking... (Cortex Agent, usually 10-30 s)"):
            try:
                answer = call_agent(history)
            except Exception as exc:  # noqa: BLE001 - show the error in the chat
                answer = {"role": "assistant", "text": f"Sorry, the agent call failed: {exc}"}
        history.append(answer)
        render_message(answer, len(history) - 1)


# ---------- Header ----------

st.title("EV_DEMO - Washington EV Population")
head_l, head_r = st.columns([4, 1])
with head_r:
    st.button("Refresh data", icon=":material/refresh:", on_click=st.cache_data.clear)
    watch_data_version()

snapshots = load_snapshots()
snap_options = list(snapshots["SNAPSHOT_DATE"])
with head_l:
    snap = st.selectbox(
        "Snapshot (tabs 3 and 4)", snap_options, index=len(snap_options) - 1,
        format_func=lambda d: d.strftime("%Y-%m"),
    )

TAB_LABELS = [
    "Ask (AI)", "1. Lineage", "2. Monthly adoption", "3. BEV x PHEV by county", "4. Price & Range",
    "5. Operations", "6. Data quality", "7. FinOps",
]
try:
    # Chat and Lineage come first, but the app opens on Monthly adoption
    tab_ask, tab_lineage, tab1, tab2, tab_price, tab_ops, tab_dq, tab_finops = st.tabs(
        TAB_LABELS, default="2. Monthly adoption")
except TypeError:  # older Streamlit without st.tabs(default=)
    tab_ask, tab_lineage, tab1, tab2, tab_price, tab_ops, tab_dq, tab_finops = st.tabs(TAB_LABELS)

# ---------- Tab 4 views (Price / Range selector) ----------
def range_view() -> None:
    rng = for_snapshot(load_range_by_model_all(), snap)
    # Top 5 BEV union top 5 PHEV in one chart, colored by type
    top = pd.concat([rng[rng["EV_TYPE_CODE"] == t].head(5) for t in ("BEV", "PHEV")])
    # Label carries the type: BMW I3 / KIA NIRO exist as BEV and PHEV and would stack in one bar
    top = numeric(top, ["AVG_RANGE_MI"])
    top = top.assign(MODEL_LABEL=top["MODEL_NAME"] + " (" + top["EV_TYPE_CODE"] + ", "
                     + top["AVG_RANGE_MI"].round().astype(int).astype(str) + " mi)")
    st.subheader("Top 5 BEV and top 5 PHEV models by average electric range")
    # Same style as the price chart: model name inside each bar, thick bars with little spacing
    y = alt.Y("MODEL_LABEL:N", sort=alt.EncodingSortField("AVG_RANGE_MI", order="descending"), axis=None,
              scale=alt.Scale(paddingInner=0.08))
    bars = alt.Chart(top).mark_bar().encode(
        x=alt.X("AVG_RANGE_MI:Q", title="Average electric range (mi)", scale=alt.Scale(zero=True)),
        y=y,
        color=alt.Color("EV_TYPE_CODE:N", title=None, legend=alt.Legend(orient="top")),
        tooltip=["MODEL_LABEL", "EV_TYPE_CODE", alt.Tooltip("AVG_RANGE_MI:Q", format=",.0f")],
    )
    labels = alt.Chart(top).mark_text(align="left", dx=6, fontWeight="bold").encode(
        x=alt.value(0), y=y, text="MODEL_LABEL:N"
    )
    st.altair_chart((bars + labels).properties(height=44 * len(top)), width="stretch")
    st.dataframe(top.drop(columns=["MODEL_LABEL", "COVERAGE_PCT"]), hide_index=True, width="stretch")
    st.caption(
        f"Only models with at least {MIN_RANGE_SAMPLE} vehicles with researched range (all model years). "
        "Range 0 in the source means 'not researched' and is excluded."
    )


# Reference price (average MSRP, cheapest first)
def price_view() -> None:
    st.subheader("Models with the lowest reference price (average base MSRP)")
    cov = for_snapshot(load_msrp_coverage_all(), snap).iloc[0]
    msrp = for_snapshot(load_msrp_models_all(), snap)
    st.warning(
        f"Small sample: base MSRP is known for only {int(cov['WITH_MSRP']):,} of "
        f"{int(cov['VEHICLES']):,} vehicles ({100 * cov['WITH_MSRP'] / cov['VEHICLES']:.1f}%), "
        f"in {len(msrp)} models, mostly 2016-2019. The source stopped publishing MSRP for newer "
        "models, so this ranking is illustrative and not representative of the fleet.",
        icon=":material/warning:",
    )
    # Top 5 cheapest (average MSRP) overall and among models with >= 100 mi of average range.
    # One row per group x model: a model in both groups gets two bars instead of a doubled one
    cheap = numeric(msrp, ["AVG_MSRP_USD", "AVG_RANGE_MI"]).sort_values("AVG_MSRP_USD")
    cheap = cheap.assign(
        MODEL_LABEL=cheap["MAKE"] + " " + cheap["MODEL"] + " (" + cheap["EV_TYPE_CODE"] + ", "
        + cheap["AVG_RANGE_MI"].round().astype(int).astype(str) + " mi)"
    )
    groups = pd.concat(
        [
            cheap.head(5).assign(GROUP="All models"),
            cheap[cheap["AVG_RANGE_MI"] >= 100].head(5).assign(GROUP="Range >= 100 mi"),
        ]
    )
    st.markdown("**Cheapest models by average MSRP: top 5 overall and top 5 with at least 100 mi of range**")
    # Altair (ships with Streamlit): model name inside each bar, thick bars with little spacing
    groups = groups.assign(ROW=groups["GROUP"] + " | " + groups["MODEL_LABEL"])
    y = alt.Y("ROW:N", sort=alt.EncodingSortField("AVG_MSRP_USD", order="ascending"), axis=None,
              scale=alt.Scale(paddingInner=0.08))
    bars = alt.Chart(groups).mark_bar().encode(
        x=alt.X("AVG_MSRP_USD:Q", title="Average MSRP (USD)", scale=alt.Scale(zero=True)),
        y=y,
        color=alt.Color("GROUP:N", title=None, legend=alt.Legend(orient="top")),
        tooltip=["MODEL_LABEL", "GROUP", alt.Tooltip("AVG_MSRP_USD:Q", format=",.0f"), "AVG_RANGE_MI"],
    )
    labels = alt.Chart(groups).mark_text(align="left", dx=6, fontWeight="bold").encode(
        x=alt.value(0), y=y, text="MODEL_LABEL:N"
    )
    st.altair_chart((bars + labels).properties(height=44 * len(groups)), width="stretch")
    n_range = int((cheap["AVG_RANGE_MI"] >= 100).sum())
    if n_range < 5:
        st.caption(f"Only {n_range} models with known MSRP reach 100 mi of average range.")
    st.dataframe(msrp, hide_index=True, width="stretch")


# ---------- Tab Ask: chat with the Cortex Agent ----------
with tab_ask:
    ask_tab()

# ---------- Tab 2: month-over-month adoption ----------
with tab1:
    demo_controls()
    adoption = load_adoption()
    totals = adoption.groupby("SNAPSHOT_DATE", as_index=False)[["VEHICLES", "CAFV_ELIGIBLE"]].sum()
    last = totals.iloc[-1]
    prev = totals.iloc[-2] if len(totals) > 1 else None
    bev_last = adoption[(adoption["SNAPSHOT_DATE"] == last["SNAPSHOT_DATE"]) & (adoption["EV_TYPE_CODE"] == "BEV")]["VEHICLES"].sum()

    c1, c2, c3 = st.columns(3)
    c1.metric(
        "Registered EVs", f"{int(last['VEHICLES']):,}",
        delta=f"{int(last['VEHICLES'] - prev['VEHICLES']):+,} MoM" if prev is not None else None,
    )
    c2.metric("BEV share", f"{100 * bev_last / last['VEHICLES']:.1f}%")
    c3.metric("CAFV eligible", f"{100 * last['CAFV_ELIGIBLE'] / last['VEHICLES']:.1f}%")

    chart = adoption.assign(SNAPSHOT=adoption["SNAPSHOT_DATE"].astype(str))
    st.subheader("Vehicles per snapshot")
    st.bar_chart(numeric(chart, ["VEHICLES"]), x="SNAPSHOT", y="VEHICLES", color="EV_TYPE_CODE", stack=True)

    st.subheader("Top 5 makes by net change (last two snapshots)")
    st.dataframe(load_make_mom(), hide_index=True, width="stretch")
    st.caption("Vehicles is a snapshot count (semi-additive): compare snapshots, do not sum them.")

# Fixed classes: county totals are very skewed (King holds a large share), so a linear
# scale would paint every other county the same light blue
MAP_BLUES = ["#c6dbef", "#6baed6", "#2171b5", "#08306b"]
MAP_GREENS = ["#c7e9c0", "#74c476", "#238b45", "#00441b"]
MAP_ORANGES = ["#fdd0a2", "#fd8d3c", "#d94801", "#7f2704"]
EV_BINS = ([100, 1_000, 10_000], ["1 - 100", "100 - 1k", "1k - 10k", "10k+"])
# Selector option -> column, bins/classes, palette, legend title, label format, empty-county class.
# EVs per charger: higher = more pressure on the network (EVs of the snapshot vs today's AFDC ports).
MAP_METRICS = {
    "Total": ("VEHICLES", *EV_BINS, MAP_BLUES, "Total EVs", "count", "No data"),
    "BEV": ("BEV", *EV_BINS, MAP_BLUES, "BEV", "count", "No data"),
    "PHEV": ("PHEV", *EV_BINS, MAP_BLUES, "PHEV", "count", "No data"),
    "Chargers": ("TOTAL_PORTS", [50, 200, 1_000], ["1 - 50", "50 - 200", "200 - 1k", "1k+"],
                 MAP_GREENS, "Charging ports", "count", "No chargers"),
    "Fast chargers": ("DC_FAST_PORTS", [20, 100, 300], ["1 - 20", "20 - 100", "100 - 300", "300+"],
                      MAP_GREENS, "DC fast ports", "count", "No chargers"),
    "EVs per charger": ("EVS_PER_PORT", [1, 2, 3], ["< 1", "1 - 2", "2 - 3", "3+"],
                        MAP_ORANGES, "EVs per charging port", "ratio", "No chargers"),
}
MAP_CHARGING_COLS = ["STATIONS", "TOTAL_PORTS", "DC_FAST_PORTS", "EVS_PER_PORT", "EVS_PER_DC_FAST_PORT"]


def d3_winding(geom: dict) -> dict:
    # Snowflake emits RFC 7946 rings (exterior counter-clockwise); d3/Vega expects the
    # opposite, otherwise each county is drawn as "the whole globe minus the county"
    def ccw(r):
        return sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in pairwise(r)) > 0

    def poly(p):
        return [p[0][::-1] if ccw(p[0]) else p[0]] + [r if ccw(r) else r[::-1] for r in p[1:]]

    if geom["type"] == "Polygon":
        geom["coordinates"] = poly(geom["coordinates"])
    elif geom["type"] == "MultiPolygon":
        geom["coordinates"] = [poly(p) for p in geom["coordinates"]]
    return geom


def county_map(terr: pd.DataFrame, shapes: pd.DataFrame, metric: str) -> alt.LayerChart:
    col, bins, classes, palette, title, fmt, empty = MAP_METRICS[metric]
    cols = ["BEV", "PHEV", "VEHICLES", "BEV_SHARE_PCT"] + [c for c in MAP_CHARGING_COLS if c in terr.columns]
    stats = numeric(terr[["COUNTY"] + cols], cols).set_index("COUNTY")

    def card(row) -> dict:
        # Same tooltip on the area and on the label: EVs + charging infrastructure (when available)
        out = {"BEV": int(row["BEV"]), "PHEV": int(row["PHEV"]), "TOTAL": int(row["VEHICLES"]),
               "BEV_PCT": float(row["BEV_SHARE_PCT"])}
        for c in MAP_CHARGING_COLS:
            if c in row.index and pd.notna(row[c]):
                out[c] = float(row[c])
        return out

    features = []
    for county, geojson in shapes[["COUNTY", "GEOJSON"]].itertuples(index=False):
        props = {"COUNTY": county, "CLASS": empty}
        if county in stats.index:
            row = stats.loc[county]
            props.update(card(row))
            n = row[col] if col in row.index else None
            if pd.notna(n) and n > 0:
                props["CLASS"] = classes[sum(n > b for b in bins)]
        features.append({"type": "Feature", "geometry": d3_winding(json.loads(geojson)), "properties": props})
    data = alt.InlineData(values={"type": "FeatureCollection", "features": features},
                          format=alt.DataFormat(property="features", type="json"))
    tips = [("COUNTY", "County", None), ("TOTAL", "EVs", ","), ("BEV", "BEV", ","), ("PHEV", "PHEV", ","),
            ("BEV_PCT", "% BEV", ".1f")]
    if "TOTAL_PORTS" in stats.columns:
        tips += [("STATIONS", "Charging stations", ","), ("TOTAL_PORTS", "Charging ports", ","),
                 ("DC_FAST_PORTS", "DC fast ports", ","), ("EVS_PER_PORT", "EVs per port", ".1f"),
                 ("EVS_PER_DC_FAST_PORT", "EVs per DC fast port", ".1f")]

    def tooltip(prefix: str) -> list:
        return [alt.Tooltip(f"{prefix}{f}:{'N' if f == 'COUNTY' else 'Q'}", title=t, **({"format": x} if x else {}))
                for f, t, x in tips]

    areas = alt.Chart(data).mark_geoshape(stroke="white", strokeWidth=0.8).encode(
        color=alt.Color("properties.CLASS:N", title=title,
                        scale=alt.Scale(domain=classes + [empty], range=palette + ["#9e9e9e"]),
                        legend=alt.Legend(orient="right")),
        tooltip=tooltip("properties."),
    ).project(type="mercator")
    # Value of the selected metric at each county centroid, visible without hovering
    # Label = value of the selector; hovering the label shows the same full card as the area
    pts = numeric(shapes[["COUNTY", "LON", "LAT"]], ["LON", "LAT"]).merge(
        stats, left_on="COUNTY", right_index=True, how="inner")
    pts = pts.rename(columns={"VEHICLES": "TOTAL", "BEV_SHARE_PCT": "BEV_PCT"})
    src = {"VEHICLES": "TOTAL"}.get(col, col)
    if src not in pts.columns:
        pts = pts.iloc[0:0].assign(N=[])
    else:
        pts = pts.assign(N=pts[src])
    pts = pts[pts["N"].fillna(0) > 0]
    if fmt == "ratio":
        label = pts["N"].map(lambda n: f"{n:.1f}")
    else:
        label = pts["N"].map(lambda n: f"{n / 1000:.1f}k" if n >= 1000 else f"{n:.0f}")
    pts = pts.assign(LABEL=label, DARK=pts["N"] > bins[1])
    labels = alt.Chart(pts).mark_text(fontSize=11, fontWeight="bold").encode(
        longitude="LON:Q", latitude="LAT:Q", text="LABEL:N",
        color=alt.condition("datum.DARK", alt.value("white"), alt.value("#08306b")),
        tooltip=tooltip(""),
    ).project(type="mercator")
    return (areas + labels).properties(height=460)


# ---------- Tab 3: BEV x PHEV by county ----------
with tab2:
    terr = for_snapshot(load_territory_all(), snap)
    charging = for_snapshot(load_charging_county_all(), snap)
    if not charging.empty:
        terr = terr.merge(charging, on="COUNTY", how="left")
    shapes = load_county_shapes()
    if not shapes.empty:
        st.subheader(f"EVs and charging by County, Washington State - {snap:%Y-%m}")
        options = list(MAP_METRICS) if not charging.empty else ["Total", "BEV", "PHEV"]
        metric = st.segmented_control("Show", options, default="Total", key="map_metric") or "Total"
        st.altair_chart(county_map(terr, shapes, metric), width="stretch")
        st.caption("Grey: no registered EVs (or no chargers) in the county. Charging stations: AFDC today "
                   "(Openflow CDC); EVs: selected snapshot. Source of the county outlines: "
                   "U.S. Census Block Group Metadata with Geometry (Snowflake Marketplace).")
    top = terr.head(15)
    st.subheader(f"Top 15 Washington counties - {snap:%Y-%m}")
    st.bar_chart(
        numeric(top.melt(id_vars="COUNTY", value_vars=["BEV", "PHEV"], var_name="TYPE", value_name="N"), ["N"]),
        x="COUNTY", y="N", color="TYPE", stack=True, horizontal=True, sort="-N",
    )
    st.dataframe(terr.drop(columns=["BEV_SHARE_PCT", "EVS_PER_DC_FAST_PORT"], errors="ignore"),
                 hide_index=True, width="stretch")

# ---------- Tab 4: price & range (selector between the two views) ----------
with tab_price:
    view = st.segmented_control("View", ["Price", "Range"], default="Price", key="price_range_view") or "Price"
    if view == "Price":
        price_view()
    else:
        range_view()

# ---------- Tab 1: lineage (where does each object come from, what does it feed?) ----------
with tab_lineage:
    lin_pipeline = st.segmented_control(
        "Pipeline", ["EV registrations (batch)", "Charging stations (Openflow CDC)"],
        default="EV registrations (batch)", key="lineage_pipeline",
    ) or "EV registrations (batch)"
    lin_cdc = lin_pipeline.startswith("Charging")
    with st.spinner("Reading lineage..."):
        lin_objects = load_lineage_objects()
        try:
            lin_native = load_cdc_lineage_edges() if lin_cdc else load_lineage_edges()
        except Exception as exc:  # noqa: BLE001 - CDC layer is optional (steps 15-19)
            st.info(f"Charging stations CDC is not deployed in this account ({exc}).", icon=":material/info:")
            lin_cdc, lin_native = False, load_lineage_edges()
    lin_edges, lin_kinds = lineage_graph(lin_native, lin_objects, CDC_DECLARED_EDGES if lin_cdc else DECLARED_EDGES)
    n_declared = sum(1 for e in lin_edges if e[2])

    l1, l2, l3, l4 = st.columns(4)
    l1.metric("Objects", len(lin_kinds))
    l2.metric("Native edges", len(lin_edges) - n_declared)
    l3.metric("Declared edges", n_declared)
    l4.metric("Layers", len({lineage_layer(n) for n in lin_kinds}))

    st.subheader("End-to-end lineage: " + ("charging stations (Openflow CDC)" if lin_cdc else "business pipeline"))
    focus = st.selectbox(
        "Focus on an object (highlights everything upstream and downstream)",
        ["(none)", *sorted(lin_kinds)], key="lineage_focus_cdc" if lin_cdc else "lineage_focus",
    )
    render_lineage(lin_edges, lin_kinds, None if focus == "(none)" else focus, cdc=lin_cdc)
    if lin_cdc:
        st.caption(
            "Solid edges: Snowflake lineage (SNOWFLAKE.CORE.GET_LINEAGE), from the Openflow-owned Bronze table to "
            "Silver, Gold (dbt) and the Semantic View. Dashed edges: declared by the project, outside Snowflake "
            "lineage (NREL AFDC API, daily load task and procedure into Snowflake Postgres, Openflow CDC connector "
            "and its 08-20h window tasks, agent and app). Live state: tab 5; data quality: tab 6 (pipeline 'Charging stations')."
        )
        with st.expander("Design trade-offs (charging stations CDC)", icon=":material/balance:"):
            st.dataframe(pd.DataFrame(CDC_TRADE_OFFS, columns=["DECISION", "WHY", "COST / LIMIT"]),
                         hide_index=True, width="stretch")
    else:
        st.caption(
            "Solid edges: Snowflake lineage (SNOWFLAKE.CORE.GET_LINEAGE). Dashed edges: declared by the project, "
            "where Snowflake does not record lineage (landing file to Bronze through the stream, task and Snowpark "
            "procedure; Iceberg volume; Marketplace data; app; shares and listings). OPS objects are not shown."
        )

    st.subheader("Objects")
    base = load_snowsight_base()
    path = {"DYNAMIC_TABLE": "dynamic-table", "ICEBERG": "dynamic-table", "TABLE": "table", "VIEW": "view"}
    meta = lin_objects.set_index("OBJ")
    rows = []
    for n in sorted(lin_kinds, key=lambda x: (LINEAGE_LAYERS.get(lineage_layer(x), (9, ""))[0], x)):
        kind = lin_kinds[n]
        m = meta.loc[n] if n in meta.index else None
        schema, _, name = n.partition(".")
        rows.append({
            "LAYER": LINEAGE_LAYERS.get(lineage_layer(n), (9, lineage_layer(n)))[1],
            "OBJECT": n, "TYPE": kind.lower().replace("_", " "),
            "ROWS": int(m["ROW_COUNT"]) if m is not None and pd.notna(m["ROW_COUNT"]) else None,
            "LAST_ALTERED": m["LAST_ALTERED"] if m is not None else None,
            "OWNER": m["TABLE_OWNER"] if m is not None else None,
            "COMMENT": m["COMMENT"] if m is not None else None,
            "SNOWSIGHT": f"{base}/{schema}/{path[kind]}/{name}/lineage" if kind in path and name else None,
        })
    st.dataframe(
        pd.DataFrame(rows), hide_index=True, width="stretch",
        column_config={"SNOWSIGHT": st.column_config.LinkColumn("Snowsight", display_text="Open lineage")},
    )
    st.caption("Open lineage opens the object's Lineage tab in Snowsight (column lineage, tags). "
               "Row-level audit trail (source file to Gold, by load_id) is in tab 6, section 6.")

# ---------- Tab 5: operations (is the pipeline healthy?) ----------
def render_ops_batch() -> None:
    runs = load_runs()
    modes = load_refresh_modes()
    ops_alerts = load_alert_history()
    ops_lineage = load_lineage()

    full_count = int(modes.loc[modes["REFRESH_ACTION"] == "FULL", "REFRESHES"].sum())
    ops_days = int(ops_lineage["DAYS_SINCE_LOAD"].min()) if len(ops_lineage) else None
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Last run", runs.iloc[0]["STATUS"] if len(runs) else "-")
    c2.metric("DAG runs", len(runs), delta=f"{int((runs['STATUS'] != 'OK').sum())} not OK", delta_color="inverse")
    c3.metric("Days since last load", ops_days if ops_days is not None else "-")
    c4.metric("FULL refreshes (6 days)", full_count)
    c5.metric("Alerts triggered (6 days)", int((ops_alerts["STATE"] == "TRIGGERED").sum()))

    st.subheader("Loads (Bronze files)")
    st.dataframe(load_files(), hide_index=True, width="stretch")

    st.subheader("Task DAG runs (finalizer reconciliation)")
    st.dataframe(runs, hide_index=True, width="stretch")

    st.subheader("Dynamic Table refresh mode (last 6 days)")
    pivot = modes.pivot_table(index="DYNAMIC_TABLE", columns="REFRESH_ACTION", values="REFRESHES", fill_value=0)
    st.dataframe(pivot, width="stretch")
    st.caption("FULL/REINITIALIZE only at creation; monthly loads must be INCREMENTAL or NO_DATA.")

    st.subheader("Alerting")
    st.caption("Serverless hourly alert OPS.ALERT_EV_PIPELINE e-mails when any issue below appears.")
    al_l, al_r = st.columns(2)
    with al_l:
        st.markdown("**ALERT_EV_PIPELINE history**")
        st.dataframe(ops_alerts, hide_index=True, width="stretch")
    with al_r:
        st.markdown("**Issues the alert watches (OPS.V_PIPELINE_ISSUES)**")
        st.dataframe(load_issues(), hide_index=True, width="stretch")
    st.caption("Data quality evidence is in tab 6; cost and guardrails are in tab 7.")

# ---------- Tab 6: data quality (one section per PDF validation type) ----------
def render_dq_batch() -> None:
    with st.spinner("Loading data quality evidence..."):
        dq = load_dq()
        runs_dq = load_runs()
        schema_files = load_schema_files()
        expected = load_expected_fields()
        orphans = load_orphans()
        lineage = load_lineage()
        alerts = load_alert_history()
        history = load_dq_history()
        quarantine = load_quarantine()

    def exp_pass(*names: str) -> bool:
        sel = dq[dq["EXPECTATION_NAME"].isin(names)]
        return len(sel) == len(names) and bool((sel["STATUS"] == "PASS").all())

    latest_schema = schema_files.iloc[0]["VS_PREVIOUS_FILE"] if len(schema_files) else "-"
    missing_fields = int((expected["STATUS"] == "MISSING").sum())
    critical_rows = int(quarantine.loc[quarantine["SEVERITY"] == "CRITICAL", "ROWS_FLAGGED"].sum())
    last_run = runs_dq.iloc[0] if len(runs_dq) else None
    total_orphans = int(orphans["ORPHANS"].sum())
    days_since = int(lineage["DAYS_SINCE_LOAD"].min()) if len(lineage) else None
    lineage_ok = bool(lineage["LINEAGE_OK"].all()) if len(lineage) else False
    alert_errors = int(alerts["SQL_ERROR_MESSAGE"].notna().sum())

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("DMF expectations PASS", f"{int((dq['STATUS'] == 'PASS').sum())}/{len(dq)}")
    k2.metric("Critical rows in quarantine", critical_rows)
    k3.metric("Last run reconciled", "OK" if last_run is not None and bool(last_run["RECONCILIATION_OK"]) else "FAIL")
    k4.metric("Schema vs previous file", latest_schema)

    def flag(ok: bool) -> str:
        return "OK" if ok else "ATTENTION"

    st.subheader("Validation types (PDF, item 3) and live status")
    st.dataframe(
        pd.DataFrame(
            [
                ("Schema", "Fingerprint + column list per file (Bronze); 17 Silver fields checked",
                 flag(latest_schema in ("SAME", "BASELINE") and missing_fields == 0)),
                ("Completeness", "Quarantine rules *_MISSING / DOL_ID; DMF NULL_COUNT on keys and FKs",
                 flag(exp_pass("NO_NULL_VEHICLE_ID", "NO_NULL_SNAPSHOT", "NO_NULL_MODEL_KEY", "NO_NULL_GEO_KEY"))),
                ("Uniqueness", "Rule DUPLICATE_KEY; custom DMF on (dol_vehicle_id, snapshot_date); dbt unique",
                 flag(exp_pass("UNIQUE_KEY"))),
                ("Referential integrity", "Live orphan check below; DMF null FKs; dbt relationships",
                 flag(total_orphans == 0)),
                ("Business rules", "Quarantine rules (range, model year, EV type, VIN, CAFV); DMF no critical",
                 flag(exp_pass("NO_CRITICAL"))),
                ("Freshness", "DMF FRESHNESS on Bronze loaded_at <= 35 days (daily CRON)",
                 flag(exp_pass("MONTHLY_LOAD"))),
                ("Row count reconciliation", "Finalizer per DAG run; DMF aggregate - fact = 0",
                 flag(last_run is not None and bool(last_run["RECONCILIATION_OK"]) and exp_pass("AGG_RECONCILES"))),
                ("Lineage / auditability", "load_id trail file -> Bronze -> Silver -> quarantine -> Gold; run logs",
                 flag(lineage_ok)),
                ("Alerting", "Serverless hourly alert ALERT_EV_PIPELINE -> e-mail (details in tab 5)", flag(alert_errors == 0)),
                ("DQ metrics tracking", "DMF measurement history (SNOWFLAKE.LOCAL)", flag(len(history) > 0)),
            ],
            columns=["Validation type", "Mechanism", "Status"],
        ),
        hide_index=True, width="stretch",
    )

    st.subheader("1. Schema")
    st.markdown("**Fingerprint per file** (MD5 of the business fields and their types, recorded at ingestion)")
    st.dataframe(schema_files, hide_index=True, width="stretch")
    sc_l, sc_r = st.columns(2)
    with sc_l:
        st.markdown("**Column diff: latest file vs previous**")
        st.dataframe(load_schema_diff(), hide_index=True, width="stretch", height=300)
    with sc_r:
        st.markdown("**Fields read by the Silver, present in the latest file**")
        st.dataframe(expected, hide_index=True, width="stretch", height=300)
    st.warning(
        "Schema changes are shown here but not yet detected automatically: no alert fires on a new "
        "fingerprint. Schema change management (gap I2) will be added to this section.",
        icon=":material/warning:",
    )

    st.subheader("2. Completeness, uniqueness and business rules")
    st.caption(
        "Rules are data (GOVERNANCE.DQ_RULES). CRITICAL rows are kept out of the Silver; WARNING rows stay in "
        "with a flag. Electric range rule is >= 0, not > 0: 0 means 'not researched' (dataset note 4)."
    )
    ru_l, ru_r = st.columns(2)
    with ru_l:
        st.markdown("**Rule catalog**")
        rules = load_rules()
        st.dataframe(rules[~rules["RULE_CODE"].str.startswith("STATION_")], hide_index=True, width="stretch")
    with ru_r:
        st.markdown("**Quarantine by rule and snapshot**")
        st.dataframe(quarantine, hide_index=True, width="stretch")

    st.subheader("3. Referential integrity (live orphan check)")
    st.dataframe(orphans, hide_index=True, width="stretch")

    st.subheader("4. Freshness")
    f1, f2 = st.columns(2)
    f1.metric("Days since last load", days_since if days_since is not None else "-")
    fresh = dq[dq["EXPECTATION_NAME"] == "MONTHLY_LOAD"]
    f2.metric("DMF FRESHNESS (limit 35 days)", fresh.iloc[0]["STATUS"] if len(fresh) else "-")

    st.subheader("5. Row count reconciliation (Bronze = Silver + excluded = Gold fact = aggregate)")
    recon = numeric(
        runs_dq[["STARTED_AT_BRT", "BRONZE_ROWS", "SILVER_ROWS", "GOLD_FACT_ROWS", "GOLD_AGG_VEHICLES"]].dropna(),
        ["BRONZE_ROWS", "SILVER_ROWS", "GOLD_FACT_ROWS", "GOLD_AGG_VEHICLES"],
    )
    st.line_chart(recon, x="STARTED_AT_BRT", height=220)
    st.dataframe(
        runs_dq[["STARTED_AT_BRT", "STATUS", "BRONZE_ROWS", "EXCLUDED_ROWS", "SILVER_ROWS", "GOLD_FACT_ROWS",
                 "GOLD_AGG_VEHICLES", "RECONCILIATION_OK", "FAILED_TASKS"]],
        hide_index=True, width="stretch",
    )
    st.caption("FAILED runs are test incidents kept on purpose: the finalizer caught the mismatch and raised.")

    st.subheader("6. Lineage and auditability (row trail per source file)")
    st.dataframe(lineage, hide_index=True, width="stretch")
    st.markdown("**Landing events (stage stream, consumed by the DAG or the demo reset)**")
    st.dataframe(load_landing_events(), hide_index=True, width="stretch")

    st.subheader("7. Data quality metrics tracking")
    st.markdown("**Latest measurement per expectation**")
    st.dataframe(dq, hide_index=True, width="stretch")
    if len(history):
        trend = history.assign(MEASURED_HOUR=history["MEASURED_BRT"].dt.floor("h"))
        trend = trend.groupby(["MEASURED_HOUR", "STATUS"], as_index=False).size()
        st.markdown("**Measurements per hour, PASS vs FAIL**")
        st.bar_chart(trend, x="MEASURED_HOUR", y="size", color="STATUS", height=220)
        st.markdown("**Failed measurements (history)**")
        st.dataframe(history[history["STATUS"] == "FAIL"], hide_index=True, width="stretch")

    st.info(
        "Not in this tab: dbt test results (not stored in Snowflake; see the dbt build log); "
        "the alert e-mail itself (inbox); the Snowsight lineage graph (not embeddable); "
        "the negative fixture test (documented in the journal; its FAIL measurements appear above).",
        icon=":material/info:",
    )

# ---------- Tab 7: FinOps (what does it cost, what is protected?) ----------
STATUS_COLOR = {"OK": "#c7e9c0", "WARNING": "#fdd49e", "MISSING": "#fcbba1"}  # traffic light
# Column -> width of the guardrails table (sums to 100%: no horizontal scroll)
GUARD_COLS = {"GUARDRAIL": "15%", "SCOPE": "22%", "CONFIGURED": "20%", "CURRENT_VALUE": "11%",
              "STATUS": "9%", "HOW_TO_CHANGE": "23%"}

with tab_finops:
    st.caption("Source: SNOWFLAKE.ACCOUNT_USAGE (account level, up to a few hours of latency). "
               "USD = credits x OPS.COST_PARAMS.CREDIT_PRICE_USD.")
    with st.spinner("Loading cost data..."):
        mtd = numeric(load_cost_mtd(), ["CREDITS_MTD", "USD_MTD", "CREDITS_PROJECTED", "USD_PROJECTED"])
        by_user = numeric(load_cost_by_user(), ["CREDITS", "USD"])
        per_load = numeric(load_cost_per_load(), ["WAREHOUSE_CREDITS", "DMF_CREDITS", "TOTAL_CREDITS", "USD"])
        guards = load_guardrails()

    covered = mtd.loc[mtd["GUARDRAIL"] != "None", "CREDITS_MTD"].sum()
    total_mtd = mtd["CREDITS_MTD"].sum()
    quota_cfg = guards.loc[guards["GUARDRAIL"].str.startswith("AI quota"), "CONFIGURED"]
    quota_limit = float(quota_cfg.iloc[0].split()[0]) if len(quota_cfg) and quota_cfg.iloc[0][0].isdigit() else None
    month = by_user["USAGE_MONTH"].max() if len(by_user) else None
    ai_month = by_user[(by_user["USAGE_MONTH"] == month)
                       & (by_user["CATEGORY"].str.startswith("AI") | by_user["CATEGORY"].str.startswith("Development"))
                       & ~by_user["USER_GROUP"].str.startswith(("EV_INSIGHTS_APP", "Pipeline"))]
    top_ai = ai_month.groupby("USER_GROUP")["CREDITS"].sum().sort_values(ascending=False)

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Credits this month", f"{total_mtd:,.1f}", f"US$ {mtd['USD_MTD'].sum():,.0f}", delta_color="off")
    k2.metric("Projected month end", f"{mtd['CREDITS_PROJECTED'].sum():,.1f}",
              f"US$ {mtd['USD_PROJECTED'].sum():,.0f}", delta_color="off")
    k3.metric("Spend under a guardrail", f"{100 * covered / total_mtd:.0f}%" if total_mtd else "-")
    k4.metric("Avg cost per load", f"{per_load['TOTAL_CREDITS'].mean():.3f} cr" if len(per_load) else "-",
              f"US$ {per_load['USD'].mean():.2f}" if len(per_load) else None, delta_color="off")
    if quota_limit and len(top_ai):
        k5.metric("AI quota, top user", f"{100 * top_ai.iloc[0] / quota_limit:.0f}%",
                  f"{top_ai.index[0]}: {top_ai.iloc[0]:.1f} / {quota_limit:.0f} cr", delta_color="off")
    else:
        k5.metric("AI quota, top user", "-")

    # 1. Guardrails
    st.subheader("1. Guardrails")
    # st.dataframe cannot wrap text inside cells: static HTML table, full width, wrapped cells
    cols = [c for c in GUARD_COLS if c in guards.columns]
    head = "".join(f'<th style="width:{GUARD_COLS[c]}">{html.escape(c.replace("_", " ").title())}</th>' for c in cols)
    body = "".join(
        "<tr>" + "".join(
            f'<td style="background:{STATUS_COLOR.get(r[c], "")}">{html.escape(str(r[c]))}</td>' if c == "STATUS"
            else f"<td>{html.escape(str(r[c]))}</td>"
            for c in cols
        ) + "</tr>"
        for _, r in guards.iterrows()
    )
    st.markdown(
        '<table class="ev-guards" style="width:100%; table-layout:fixed; border-collapse:collapse; font-size:0.85rem">'
        f"<thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"
        "<style>.ev-guards td, .ev-guards th {white-space:normal; overflow-wrap:anywhere; vertical-align:top;"
        " padding:6px 8px; border-bottom:1px solid rgba(128,128,128,0.25); text-align:left}</style>",
        unsafe_allow_html=True,
    )
    st.caption("The resource monitor caps only the warehouse. The AI quota blocks a user at the limit (CoCo "
               "included); the AI budget only e-mails. Queries and agent calls made through the app run as "
               "Snowflake-managed service users (EV_INSIGHTS_APP below), which a quota cannot select.")

    # 2. Spend by category
    st.subheader("2. Spend by category")
    sp_l, sp_r = st.columns([2, 3])
    with sp_l:
        st.markdown("**This month and projection**")
        st.dataframe(mtd[[c for c in mtd.columns if c != "GUARDRAIL"] + ["GUARDRAIL"]], hide_index=True, width="stretch")
    with sp_r:
        st.markdown("**Daily credits, last 30 days**")
        daily = numeric(load_cost_daily(), ["CREDITS"])
        # One band per day (ordinal axis): wide bars, label "Fri 18" without time; dates out of the Vega spec
        daily = daily.assign(USAGE_DATE=pd.to_datetime(daily["USAGE_DATE"])).sort_values("USAGE_DATE")
        daily = daily.assign(DAY=daily["USAGE_DATE"].dt.strftime("%a %d")).drop(columns="USAGE_DATE")
        st.altair_chart(
            alt.Chart(daily).mark_bar().encode(
                x=alt.X("DAY:O", sort=daily["DAY"].unique().tolist(), title=None,
                        scale=alt.Scale(paddingInner=0.15), axis=alt.Axis(labelAngle=-45, labelFontSize=11)),
                y=alt.Y("CREDITS:Q", title="Credits", stack=True),
                color=alt.Color("CATEGORY:N", title=None, legend=alt.Legend(orient="top", columns=3)),
                tooltip=["DAY", "CATEGORY", alt.Tooltip("CREDITS:Q", format=",.3f")],
            ).properties(height=320),
            width="stretch",
        )

    # 3. Spend per user
    st.subheader("3. Spend per user")
    months = sorted(by_user["USAGE_MONTH"].unique(), reverse=True)
    if months:
        sel_month = st.selectbox("Month", months, format_func=lambda d: d.strftime("%Y-%m"), key="finops_month")
        um = by_user[by_user["USAGE_MONTH"] == sel_month]
        order = um.groupby("USER_GROUP")["CREDITS"].sum().sort_values(ascending=False).index.tolist()
        # Dates are dropped: datetime.date values are not serializable in the Vega-Lite spec
        um_chart = um.drop(columns="USAGE_MONTH")
        totals = um_chart.groupby("USER_GROUP", as_index=False)["CREDITS"].sum()
        # Thick bars, readable user names; value labels follow the app theme (white on dark)
        y_user = alt.Y("USER_GROUP:N", sort=order, title=None,
                       scale=alt.Scale(paddingInner=0.2, paddingOuter=0.1),
                       axis=alt.Axis(labelFontSize=13, labelLimit=320, labelPadding=8))
        text_color = "#fafafa" if st.context.theme.type == "dark" else "#31333f"
        bars = alt.Chart(um_chart).mark_bar().encode(
            x=alt.X("CREDITS:Q", title="Credits", stack=True, scale=alt.Scale(nice=True)),
            y=y_user,
            color=alt.Color("CATEGORY:N", title=None, legend=alt.Legend(orient="top", labelFontSize=12)),
            tooltip=["USER_GROUP", "CATEGORY", alt.Tooltip("CREDITS:Q", format=",.3f"),
                     alt.Tooltip("USD:Q", format=",.2f")],
        )
        # Total at the end of each bar: users with little spend stay readable
        labels = alt.Chart(totals).mark_text(align="left", dx=6, fontSize=13, fontWeight="bold",
                                             color=text_color).encode(
            x="CREDITS:Q", y=y_user, text=alt.Text("CREDITS:Q", format=",.2f"),
        )
        # Height per row (step), not per chart: bars keep their thickness for any number of users
        st.altair_chart((bars + labels).properties(height=alt.Step(56)), width="stretch")
        st.dataframe(um.drop(columns="USAGE_MONTH"), hide_index=True, width="stretch")
        st.caption("Development (CoCo) is the coding assistant used to build the demo, not part of the solution. "
                   "SYSTEM runs tasks and Dynamic Table refreshes. AI Functions show only the user id.")

    # 4. Cost per load
    st.subheader("4. Cost per load (Task DAG run)")
    st.dataframe(per_load, hide_index=True, width="stretch")
    st.caption("Warehouse = queries of the run's tasks and their Dynamic Table refreshes; DMF = data quality "
               "measurements in the run's hours (estimate). Transfer to GCS (Iceberg) is in section 6.")

    # 5. AI detail
    st.subheader("5. AI usage of the solution (last 30 days)")
    st.dataframe(load_cost_ai(), hide_index=True, width="stretch")

    # 6. Storage and transfer
    st.subheader("6. Storage and data transfer")
    stl, str_ = st.columns(2)
    with stl:
        st.markdown("**Storage by layer** (Iceberg bytes live in GCS, billed by the cloud provider)")
        st.dataframe(load_storage(), hide_index=True, width="stretch")
    with str_:
        st.markdown("**Data transferred, last 30 days**")
        st.dataframe(load_transfer(), hide_index=True, width="stretch")

    with st.expander("Cost since EV_DEMO creation (OPS.V_COST_SUMMARY)"):
        st.dataframe(load_cost(), hide_index=True, width="stretch")


# ---------- Tabs 5 and 6, charging stations (Openflow CDC) view ----------
def render_ops_cdc() -> None:
    cdc = cdc_state_or_none()
    if cdc is None:
        return
    runs = load_afdc_runs()
    last = runs.iloc[0] if len(runs) else None
    k = st.columns(5)
    k[0].metric("Active stations (Gold)", f"{int(cdc['GOLD']):,}")
    k[1].metric("Last AFDC load", f"{last['RUN_AT_BRT']:%d/%m %H:%M}" if last is not None else "-",
                last["STATUS"] if last is not None else None, delta_color="off")
    lat = last["REPLICATION_S"] if last is not None else None
    k[2].metric("CDC latency (Postgres -> Bronze)", f"{int(lat)} s" if pd.notna(lat) else "pending")
    in_sync = cdc["PG_ROWS"] == cdc["BRONZE"] == cdc["SILVER"] == cdc["GOLD"]
    k[3].metric("Postgres = Bronze = Silver = Gold", "OK" if in_sync else "syncing")
    k[4].metric("Openflow window", "open" if cdc["IN_WINDOW"] else "closed",
                f"{cdc['W_START']}h-{cdc['W_END']}h BRT", delta_color="off")

    st.subheader("Live flow: AFDC API -> Snowflake Postgres -> Openflow CDC -> Bronze -> Silver -> Gold")
    st.graphviz_chart(cdc_flow_dot(cdc), width="stretch")
    st.caption("Green: stage healthy and in sync with the previous one. Soft deletes: removed stations stay in "
               "Bronze/Silver with _SNOWFLAKE_DELETED / is_active = FALSE; Gold keeps active stations only.")

    with st.container(border=True):
        st.markdown("**Live demo: change the source and watch the CDC**")
        if st.session_state.get("afdc_in_flight"):
            st.info("Change applied in Postgres: replicating...", icon=":material/hourglass_top:")
            poll_cdc()
        elif not cdc["IN_WINDOW"]:
            st.warning("Outside the Openflow window: the runtime is suspended, changes would wait in the "
                       "replication slot. Try between " f"{cdc['W_START']}h and {cdc['W_END']}h (BRT).",
                       icon=":material/schedule:")
        else:
            b1, b2 = st.columns(2)
            with b1.popover("Simulate a change at the source", icon=":material/sync_alt:"):
                st.write("Run an AFDC load with a fictitious date: a different random 97-99% sample, so a "
                         "few percent of the stations are inserted and deleted in Postgres.")
                if st.button("Confirm simulation", type="primary", key="afdc_sim"):
                    afdc_change("SIMULATE")
                    st.session_state["afdc_in_flight"] = True
                    st.rerun()
            with b2.popover("Restore today's data", icon=":material/restart_alt:"):
                st.write("Run the AFDC load with today's date (back to the daily sample).")
                if st.button("Confirm restore", type="primary", key="afdc_restore"):
                    afdc_change("RESTORE")
                    st.session_state["afdc_in_flight"] = True
                    st.rerun()
        msg = st.session_state.pop("afdc_msg", None)
        if msg:
            st.caption(f"{msg[0].lower()} result: {msg[1]}")

    st.subheader("Loads: changes per AFDC load (source) and arrival in Bronze")
    if len(runs):
        chart = numeric(runs.melt(id_vars="RUN_AT_BRT", value_vars=["INSERTED", "UPDATED", "DELETED"],
                                  var_name="CHANGE", value_name="ROWS"), ["ROWS"])
        # x = load time; axis labels as weekday + day of month, e.g. "Thu 24"
        st.altair_chart(
            alt.Chart(chart).mark_bar().encode(
                x=alt.X("RUN_AT_BRT:T", title="AFDC load (BRT)",
                        axis=alt.Axis(format="%a %d", labelAngle=0, tickCount="day")),
                xOffset="CHANGE:N",
                y=alt.Y("ROWS:Q", title="Rows"),
                color=alt.Color("CHANGE:N", title="Change"),
                tooltip=[alt.Tooltip("RUN_AT_BRT:T", title="Load", format="%a %d %H:%M"),
                         "CHANGE:N", alt.Tooltip("ROWS:Q", format=",")],
            ),
            width="stretch",
        )
        st.dataframe(runs, hide_index=True, width="stretch")
        st.caption("Each load writes afdc.load_log in Postgres; REPLICATION_S = seconds until that row arrived "
                   "in BRONZE_AFDC (Openflow). Updates count only attribute changes (NREL updated_at is not "
                   "hashed). Loads with a far-future LOAD_DATE are demo simulations.")

    st.subheader("Latest changes applied (Silver, last 2 days)")
    changes = load_station_changes()
    if changes.empty:
        st.caption("No inserts or deletes in the last 2 days.")
    else:
        st.dataframe(changes, hide_index=True, width="stretch")
    st.caption("Data quality of the stations is in tab 6 (pipeline \"Charging stations\"); the end-to-end "
               "lineage and the design trade-offs are in tab 1.")


def render_dq_cdc() -> None:
    cdc = cdc_state_or_none()
    if cdc is None:
        return
    runs = load_afdc_runs()
    quarantine = load_station_quarantine()
    last = runs.iloc[0] if len(runs) else None
    critical = int(quarantine.loc[quarantine["SEVERITY"] == "CRITICAL", "STATIONS"].sum()) if len(quarantine) else 0
    in_sync = cdc["PG_ROWS"] == cdc["BRONZE"] == cdc["SILVER"] == cdc["GOLD"]
    hours = ((pd.Timestamp.now(tz=BRT).tz_localize(None) - last["RUN_AT_BRT"]).total_seconds() / 3600
             if last is not None else None)

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Station rules", f"{len(station_rules(load_rules()))}")
    k2.metric("Critical stations in quarantine", critical)
    k3.metric("Postgres = Bronze = Silver = Gold", "OK" if in_sync else "syncing")
    k4.metric("Hours since last AFDC load", f"{hours:.0f}" if hours is not None else "-")

    st.subheader("2. Completeness, validity and consistency rules")
    st.caption("Same rule catalog as the EV pipeline (GOVERNANCE.DQ_RULES, codes STATION_*). CRITICAL stations "
               "are kept out of the Silver; WARNING stations stay in with a flag. One UNION ALL branch per rule "
               "in SILVER.EV_STATION_QUARANTINE keeps the Dynamic Table incremental.")
    ru_l, ru_r = st.columns(2)
    with ru_l:
        st.markdown("**Rule catalog (stations)**")
        st.dataframe(station_rules(load_rules()), hide_index=True, width="stretch")
    with ru_r:
        st.markdown("**Quarantine by rule**")
        st.dataframe(quarantine, hide_index=True, width="stretch")

    st.subheader("4. Freshness")
    st.caption("Daily load OPS.T_LOAD_AFDC_PG (06:00 PST); Openflow replicates within the 08-20h BRT window.")
    f1, f2 = st.columns(2)
    f1.metric("Last AFDC load", f"{last['RUN_AT_BRT']:%d/%m %H:%M}" if last is not None else "-",
              last["STATUS"] if last is not None else None, delta_color="off")
    lat = last["REPLICATION_S"] if last is not None else None
    f2.metric("Replication Postgres -> Bronze", f"{int(lat)} s" if pd.notna(lat) else "pending")

    st.subheader("5. Row count reconciliation (Postgres = Bronze = Silver = Gold, active stations)")
    r = st.columns(4)
    for c, (label, key) in zip(r, [("Postgres", "PG_ROWS"), ("Bronze", "BRONZE"), ("Silver", "SILVER"),
                                   ("Gold", "GOLD")]):
        ok = cdc[key] == cdc["PG_ROWS"]
        c.metric(label, f"{int(cdc[key]):,}", "in sync" if ok else "waiting", delta_color="normal" if ok else "off")
    if len(runs):
        st.dataframe(runs[["RUN_AT_BRT", "LOAD_DATE", "STATUS", "STATIONS_READ", "KEPT", "PG_ROWS"]],
                     hide_index=True, width="stretch")
    st.caption("Bronze and Silver also keep removed stations (soft deletes); the counts above are active stations. "
               "Readiness checks CHARGING_SILVER and CHARGING_GOLD run the same reconciliation.")

    st.subheader("6. Lineage and auditability")
    st.caption("afdc.load_log (Postgres) is replicated to BRONZE_AFDC.LOAD_LOG: every load is traceable from the "
               "API call to Bronze. Object lineage: tab 1, pipeline \"Charging stations (Openflow CDC)\".")


def station_rules(rules: pd.DataFrame) -> pd.DataFrame:
    return rules[rules["RULE_CODE"].str.startswith("STATION_")]


with tab_ops:
    if pipeline_selector("ops_pipeline"):
        render_ops_cdc()
    else:
        render_ops_batch()

with tab_dq:
    if pipeline_selector("dq_pipeline"):
        with st.spinner("Loading data quality evidence..."):
            render_dq_cdc()
    else:
        render_dq_batch()
