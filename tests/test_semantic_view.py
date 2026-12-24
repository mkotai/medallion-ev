# Cortex Analyst accuracy test for EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV (step 7.4).
# For each question: ask Cortex Analyst, run the SQL it generates, and check that the
# expected value (computed now by a reference query on Gold) appears in the result.
# Questions are NOT the verified queries (new wording, PT and EN) and include traps:
# summing snapshots, utility filter fan-out, CAFV unknowns, MSRP sample size.
# Usage (Cortex Code sandbox): python3 tests/test_semantic_view.py
import json
import os
import re
import subprocess
import sys
from decimal import Decimal

import snowflake.connector

VIEW = "EV_DEMO.SEMANTIC.EV_REGISTRATIONS_SV"
LATEST = "(SELECT MAX(snapshot_date) FROM EV_DEMO.GOLD.DIM_SNAPSHOT)"
FACT = "EV_DEMO.GOLD.V_FACT_REGISTRATION_SV f JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key) JOIN EV_DEMO.GOLD.DIM_GEOGRAPHY g USING (geo_key)"

# (id, question, reference SQL returning one number, tolerance, trap description)
CASES = [
    ("fleet_latest", "How many electric vehicles are registered?",
     f"SELECT COUNT(*) FROM {FACT} WHERE f.snapshot_date = {LATEST}", 0,
     "no period: latest snapshot, never the sum of months"),
    ("fleet_january", "Quantos veículos elétricos estavam registrados em janeiro de 2023?",
     f"SELECT COUNT(*) FROM {FACT} WHERE f.snapshot_date = '2023-01-31'", 0, "explicit month"),
    ("tesla_king", "How many Teslas are registered in King county?",
     f"SELECT COUNT(*) FROM {FACT} WHERE f.snapshot_date = {LATEST} AND m.make = 'TESLA' AND g.county = 'King'", 0,
     "make + county filter"),
    ("bev_share_snohomish", "Qual o percentual de BEV no condado de Snohomish?",
     f"SELECT ROUND(100 * COUNT_IF(m.ev_type_code = 'BEV') / COUNT(*), 1) FROM {FACT} WHERE f.snapshot_date = {LATEST} AND g.county = 'Snohomish'", 0.15,
     "ratio metric in one county"),
    ("seattle_city_light", "How many EVs are served by Seattle City Light?",
     f"SELECT COUNT(*) FROM {FACT} WHERE f.snapshot_date = {LATEST} AND f.utility_names ILIKE '%CITY OF SEATTLE%'", 0,
     "utility filter must not multiply vehicles"),
    ("leaf_range", "What is the average electric range of the Nissan Leaf?",
     f"SELECT ROUND(AVG(f.electric_range_known_mi)) FROM {FACT} WHERE f.snapshot_date = {LATEST} AND m.make = 'NISSAN' AND m.model = 'LEAF'", 1,
     "average over researched range only"),
    ("cafv_pct", "Qual a porcentagem da frota elegível ao incentivo CAFV?",
     f"SELECT ROUND(100 * COUNT_IF(f.cafv_code = 'ELIGIBLE') / COUNT(*), 1) FROM {FACT} WHERE f.snapshot_date = {LATEST}", 0.15,
     "unknown eligibility counts as not eligible"),
    ("top_make", "Which manufacturer has the most EVs?",
     f"SELECT MAX(n) FROM (SELECT COUNT(*) n FROM {FACT} WHERE f.snapshot_date = {LATEST} GROUP BY m.make)", 0,
     "ranking on the latest snapshot"),
    ("phev_mom", "Quanto variou o número de PHEVs entre janeiro e fevereiro de 2023?",
     f"SELECT COUNT_IF(f.snapshot_date = '2023-02-28') - COUNT_IF(f.snapshot_date = '2023-01-31') FROM {FACT} WHERE m.ev_type_code = 'PHEV'", 0,
     "difference between snapshots, not a sum"),
    ("top_district", "Which legislative district has the most EVs?",
     f"SELECT MAX(n) FROM (SELECT COUNT(*) n FROM {FACT} WHERE f.snapshot_date = {LATEST} AND g.legislative_district IS NOT NULL GROUP BY g.legislative_district)", 0,
     "demographics proxy dimension"),
    ("model_year_2022", "Quantos EVs do ano-modelo 2022 estão registrados?",
     f"SELECT COUNT(*) FROM {FACT} WHERE f.snapshot_date = {LATEST} AND m.model_year = 2022", 0,
     "model year (YoY proxy) dimension"),
    ("msrp_avg", "What is the average base MSRP of EVs?",
     f"SELECT ROUND(AVG(f.base_msrp_known_usd)) FROM {FACT} WHERE f.snapshot_date = {LATEST}", 1,
     "average over known MSRP only (small sample)"),
    # Charging stations (step 18): today's AFDC stations; EVs per port must not fan out vehicles
    ("stations_wa", "How many public charging stations are there in Washington?",
     "SELECT COUNT(*) FROM EV_DEMO.GOLD.DIM_CHARGING_STATION", 0, "station count from the dimension"),
    ("dc_fast_king", "Quantos carregadores rápidos DC existem no condado de King?",
     "SELECT SUM(dc_fast_ports) FROM EV_DEMO.GOLD.DIM_CHARGING_STATION WHERE county = 'King'", 0,
     "ports (not stations) by county"),
    ("evs_per_port_king", "How many EVs per charging port are there in King county?",
     f"SELECT ROUND(vehicles / NULLIF(total_ports, 0), 2) FROM EV_DEMO.GOLD.V_CHARGING_COUNTY_SNAPSHOT WHERE county = 'King' AND snapshot_date = {LATEST}", 0.02,
     "ratio over county aggregates: vehicles must not be multiplied by stations"),
]


def connect():
    token = open(os.environ["SNOWFLAKE_TOKEN_FILE_PATH"]).read().strip()
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], host=os.environ["SNOWFLAKE_HOST"],
        authenticator="oauth", token=token, role="EV_ENGINEER", warehouse="COMPUTE_WH",
    )


def ask_analyst(question: str) -> str:
    out = subprocess.run(
        ["cortex", "analyst", "query", question, f"--view={VIEW}"],
        capture_output=True, text=True, timeout=240,
    ).stdout
    result = json.loads(out[out.index("{"):])["result"]
    match = re.search(r"```sql\n(.*?)```", result, re.S)
    if not match:
        raise RuntimeError("no SQL in answer: " + result[:300])
    return match.group(1)


def values(cur, sql: str) -> list:
    cur.execute(sql)
    return [v for row in cur.fetchall() for v in row if isinstance(v, (int, float, Decimal))]


def main() -> int:
    cur = connect().cursor()
    rows, passed = [], 0
    for cid, question, ref_sql, tol, trap in CASES:
        cur.execute(ref_sql)
        expected = float(cur.fetchone()[0])
        try:
            got = values(cur, ask_analyst(question))
            ok = any(abs(float(v) - expected) <= tol for v in got)
            detail = "" if ok else f"got {[float(v) for v in got[:6]]}"
        except Exception as exc:  # noqa: BLE001 - report any failure as a test result
            ok, detail = False, f"ERROR {str(exc)[:200]}"
        passed += ok
        rows.append((cid, "PASS" if ok else "FAIL", expected, trap, detail))
        print(f"[{'PASS' if ok else 'FAIL'}] {cid}: expected {expected:g} ({trap}) {detail}", flush=True)
    print(f"RESULT: {passed}/{len(CASES)} passed")
    return 0 if passed == len(CASES) else 1


if __name__ == "__main__":
    sys.exit(main())
