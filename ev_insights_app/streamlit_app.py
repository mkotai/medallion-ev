# EV_DEMO insights: adoption, territory, range/price and pipeline health.
# Reads Gold (business tabs) and OPS/GOVERNANCE (technical tab) as the app owner role.
import json
import os

import pandas as pd
import streamlit as st

st.set_page_config(page_title="EV_DEMO Insights", layout="wide")

conn = st.connection("snowflake", ttl=os.getenv("SNOWFLAKE_CONNECTION_TTL"))

MIN_RANGE_SAMPLE = 30  # min vehicles with known range for a model to be ranked
BRT = "America/Sao_Paulo"  # GMT-3 (no DST since 2019); timestamps shown in tab 5


def numeric(df: pd.DataFrame, cols: list) -> pd.DataFrame:
    # Snowflake NUMBER arrives as Decimal; charts need floats to treat it as quantitative
    return df.astype({c: "float64" for c in cols})


# ---------- Loaders (aggregated in SQL; small results) ----------

@st.cache_data(ttl="1h")
def load_snapshots() -> pd.DataFrame:
    return conn.query(
        "SELECT snapshot_date, vehicles FROM EV_DEMO.GOLD.DIM_SNAPSHOT ORDER BY snapshot_date"
    )


@st.cache_data(ttl="1h")
def load_adoption() -> pd.DataFrame:
    return conn.query(
        """
        SELECT a.snapshot_date, m.ev_type_code,
               SUM(a.vehicles) AS vehicles, SUM(a.cafv_eligible) AS cafv_eligible
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a
        JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key)
        GROUP BY 1, 2 ORDER BY 1, 2
        """
    )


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
        """
    )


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
        """
    )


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
        """
    )


@st.cache_data(ttl="1h")
def load_msrp_models_all() -> pd.DataFrame:
    return conn.query(
        """
        SELECT a.snapshot_date, m.make, m.model, m.ev_type_code,
               MIN(m.model_year) || '-' || MAX(m.model_year) AS model_years,
               SUM(a.msrp_known_cnt) AS vehicles_with_msrp,
               ROUND(SUM(a.msrp_sum) / NULLIF(vehicles_with_msrp, 0), 0) AS avg_msrp_usd,
               ROUND(SUM(a.range_sum) / NULLIF(SUM(a.range_known_cnt), 0), 0) AS avg_range_mi,
               ROUND(avg_msrp_usd / NULLIF(avg_range_mi, 0), 0) AS usd_per_mile
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY a
        JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key)
        GROUP BY 1, 2, 3, 4
        HAVING vehicles_with_msrp > 0
        ORDER BY 1, usd_per_mile NULLS LAST
        """
    )


@st.cache_data(ttl="1h")
def load_msrp_coverage_all() -> pd.DataFrame:
    return conn.query(
        """
        SELECT snapshot_date, SUM(msrp_known_cnt) AS with_msrp, SUM(vehicles) AS vehicles
        FROM EV_DEMO.GOLD.FACT_AGG_MODEL_CITY
        GROUP BY 1
        """
    )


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
        """
    )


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
        """
    )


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
        """
    )


@st.cache_data(ttl="10m")
def load_dq() -> pd.DataFrame:
    return conn.query(
        """
        SELECT table_name, expectation_name, metric, value, status,
               CONVERT_TIMEZONE('America/Sao_Paulo', measurement_time)::TIMESTAMP_NTZ AS measurement_time_brt
        FROM EV_DEMO.OPS.V_DQ_RESULTS ORDER BY status, table_name
        """
    )


@st.cache_data(ttl="10m")
def load_quarantine() -> pd.DataFrame:
    return conn.query(
        """
        SELECT q.snapshot_date, q.rule_code, r.severity, r.description,
               COUNT(*) AS rows_flagged, COUNT_IF(q.excluded_from_silver) AS rows_excluded
        FROM EV_DEMO.SILVER.EV_QUARANTINE q
        LEFT JOIN EV_DEMO.GOVERNANCE.DQ_RULES r USING (rule_code)
        GROUP BY 1, 2, 3, 4 ORDER BY 1 DESC, 5 DESC
        """
    )


@st.cache_data(ttl="1h")
def load_cost() -> pd.DataFrame:
    return conn.query(
        "SELECT kind, item, under_resource_monitor, amount, unit, usd FROM EV_DEMO.OPS.V_COST_SUMMARY ORDER BY usd DESC NULLS LAST"
    )


# ---------- Live demo controls (tab 1): March/2023 load and reset ----------
# Writes go through owner's-rights procedures in sql/09_demo_controls.sql; the app only
# issues the REMOVE of the landing file, which procedures cannot run.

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
    st.cache_data.clear()


def demo_reset() -> None:
    session = conn.session()
    session.sql(
        "REMOVE @EV_DEMO.RAW.EV_LANDING/ev_population/ElectricVehiclePopulationData_2023-03.json"
    ).collect()
    res = session.sql("CALL EV_DEMO.OPS.SP_DEMO_RESET_MARCH()").collect()[0][0]
    st.session_state["demo_msg"] = ("reset", res)
    st.cache_data.clear()


def demo_phase(s: dict) -> str:
    if s["DAG_RUNNING"] or (s["MARCH_IN_LANDING"] and not s["MARCH_IN_GOLD"]):
        return "loading"
    if s["MARCH_IN_LANDING"] or s["MARCH_IN_BRONZE"] or s["MARCH_IN_GOLD"]:
        return "loaded"
    return "idle"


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
            st.info("Load in progress: file landed, Task DAG running (ingest -> refresh -> finalizer)...",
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
            with st.popover("Reset demo (remove March)", icon=":material/restart_alt:"):
                st.write("Remove snapshot 2023-03 from landing and Bronze and refresh Silver/Gold (incremental)?")
                st.button("Confirm reset", type="primary", on_click=demo_reset, key="confirm_reset")
        msg = st.session_state.pop("demo_msg", None)
        if msg:
            kind, res = msg
            st.caption(f"{kind} result: {res}")


@st.fragment(run_every=10)
def poll_load() -> None:
    # Re-checks every 10 s while loading; reruns the whole app once the DAG finished
    s = load_demo_state()
    if demo_phase(s) != "loading":
        st.cache_data.clear()
        st.rerun(scope="app")
    st.caption(f"Checked at {pd.Timestamp.now(tz=BRT):%H:%M:%S} (BRT)")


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

snapshots = load_snapshots()
snap_options = list(snapshots["SNAPSHOT_DATE"])
with head_l:
    snap = st.selectbox(
        "Snapshot (tabs 2, 3 and 4)", snap_options, index=len(snap_options) - 1,
        format_func=lambda d: d.strftime("%Y-%m"),
    )

TAB_LABELS = ["Ask (AI)", "1. Monthly adoption", "2. BEV x PHEV by county", "3. Range", "4. Price", "5. Pipeline health"]
try:
    # Chat is the first tab, but the app opens on the dashboard
    tab_ask, tab1, tab2, tab_range, tab_price, tab_health = st.tabs(TAB_LABELS, default=TAB_LABELS[1])
except TypeError:  # older Streamlit without st.tabs(default=)
    tab_ask, tab1, tab2, tab_range, tab_price, tab_health = st.tabs(TAB_LABELS)

# ---------- Tab Ask: chat with the Cortex Agent ----------
with tab_ask:
    ask_tab()

# ---------- Tab 1: month-over-month adoption ----------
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

# ---------- Tab 2: BEV x PHEV by county ----------
with tab2:
    terr = for_snapshot(load_territory_all(), snap)
    top = terr.head(15)
    st.subheader(f"Top 15 Washington counties - {snap:%Y-%m}")
    st.bar_chart(
        numeric(top.melt(id_vars="COUNTY", value_vars=["BEV", "PHEV"], var_name="TYPE", value_name="N"), ["N"]),
        x="COUNTY", y="N", color="TYPE", stack=True, horizontal=True, sort="-N",
    )
    st.dataframe(terr.drop(columns="BEV_SHARE_PCT"), hide_index=True, width="stretch")

# ---------- Tab 3: range by model ----------
with tab_range:
    rng = for_snapshot(load_range_by_model_all(), snap)
    # Top 10 BEV union top 10 PHEV in one chart, colored by type
    top = pd.concat([rng[rng["EV_TYPE_CODE"] == t].head(10) for t in ("BEV", "PHEV")])
    # Label carries the type: BMW I3 / KIA NIRO exist as BEV and PHEV and would stack in one bar
    top = top.assign(MODEL_LABEL=top["MODEL_NAME"] + " (" + top["EV_TYPE_CODE"] + ")")
    st.subheader("Top 10 BEV and top 10 PHEV models by average electric range")
    st.bar_chart(numeric(top, ["AVG_RANGE_MI"]), x="MODEL_LABEL", y="AVG_RANGE_MI", color="EV_TYPE_CODE",
                 horizontal=True, sort="-AVG_RANGE_MI")
    st.dataframe(top.drop(columns=["MODEL_LABEL", "COVERAGE_PCT"]), hide_index=True, width="stretch")
    st.caption(
        f"Only models with at least {MIN_RANGE_SAMPLE} vehicles with researched range (all model years). "
        "Range 0 in the source means 'not researched' and is excluded."
    )

# ---------- Tab 4: reference price (USD per mile of range) ----------
with tab_price:
    st.subheader("Models with the best reference price (USD per mile of range)")
    cov = for_snapshot(load_msrp_coverage_all(), snap).iloc[0]
    msrp = for_snapshot(load_msrp_models_all(), snap)
    st.warning(
        f"Small sample: base MSRP is known for only {int(cov['WITH_MSRP']):,} of "
        f"{int(cov['VEHICLES']):,} vehicles ({100 * cov['WITH_MSRP'] / cov['VEHICLES']:.1f}%), "
        f"in {len(msrp)} models, mostly 2016-2019. The source stopped publishing MSRP for newer "
        "models, so this ranking is illustrative and not representative of the fleet.",
        icon=":material/warning:",
    )
    st.dataframe(msrp, hide_index=True, width="stretch")

# ---------- Tab 5: pipeline health ----------
with tab_health:
    runs = load_runs()
    modes = load_refresh_modes()
    dq = load_dq()

    full_count = int(modes.loc[modes["REFRESH_ACTION"] == "FULL", "REFRESHES"].sum())
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("DAG runs", len(runs), delta=f"{int((runs['STATUS'] != 'OK').sum())} not OK", delta_color="inverse")
    c2.metric("Last run", runs.iloc[0]["STATUS"] if len(runs) else "-")
    c3.metric("DMF expectations PASS", f"{int((dq['STATUS'] == 'PASS').sum())}/{len(dq)}")
    c4.metric("FULL refreshes (6 days)", full_count)

    st.subheader("Loads (Bronze files)")
    st.dataframe(load_files(), hide_index=True, width="stretch")

    st.subheader("Task DAG runs (finalizer reconciliation)")
    st.dataframe(runs, hide_index=True, width="stretch")

    st.subheader("Dynamic Table refresh mode (last 6 days)")
    pivot = modes.pivot_table(index="DYNAMIC_TABLE", columns="REFRESH_ACTION", values="REFRESHES", fill_value=0)
    st.dataframe(pivot, width="stretch")
    st.caption("FULL/REINITIALIZE only at creation; monthly loads must be INCREMENTAL or NO_DATA.")

    st.subheader("Data quality")
    dq_l, dq_r = st.columns(2)
    with dq_l:
        st.markdown("**DMF expectations (latest)**")
        st.dataframe(dq, hide_index=True, width="stretch")
    with dq_r:
        st.markdown("**Quarantine by rule and snapshot**")
        st.dataframe(load_quarantine(), hide_index=True, width="stretch")

    st.subheader("Cost since EV_DEMO creation")
    st.dataframe(load_cost(), hide_index=True, width="stretch")
