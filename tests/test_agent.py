# Cortex Agent test for EV_DEMO.SEMANTIC.EV_ASSISTANT (step 7.5).
# Runs questions through SNOWFLAKE.CORTEX.DATA_AGENT_RUN and checks the final answer text:
# the expected number (from a reference query on Gold) and the caveats the instructions require.
# Usage (Cortex Code sandbox): python3 tests/test_agent.py [ROLE]   (default EV_ANALYST, the business role)
import json
import os
import re
import sys

import snowflake.connector

AGENT = "EV_DEMO.SEMANTIC.EV_ASSISTANT"
ROLE = sys.argv[1] if len(sys.argv) > 1 else "EV_ANALYST"
LATEST = "(SELECT MAX(snapshot_date) FROM EV_DEMO.GOLD.DIM_SNAPSHOT)"
FACT = "EV_DEMO.GOLD.V_FACT_REGISTRATION_SV f JOIN EV_DEMO.GOLD.DIM_MODEL m USING (model_key) JOIN EV_DEMO.GOLD.DIM_GEOGRAPHY g USING (geo_key)"

# (id, question, reference SQL (one number) or None, required regexes in the answer, why)
CASES = [
    ("fleet_pt", "Quantos veículos elétricos estão registrados hoje?",
     f"SELECT COUNT(*) FROM {FACT} WHERE f.snapshot_date = {LATEST}",
     [r"(fevereiro|february)\s+(de\s+)?2023"], "latest month stated, no sum of months"),
    ("tesla_share_en", "What is Tesla's market share in King county?",
     f"SELECT ROUND(100 * COUNT_IF(m.make = 'TESLA') / COUNT(*), 1) FROM {FACT} WHERE f.snapshot_date = {LATEST} AND g.county = 'King'",
     [r"(EV fleet|electric[- ]vehicle fleet|among (registered )?EVs|only EVs|non-EV|non-electric|"
      r"electric vehicles only|share of (registered )?electric vehicles|frota)"], "share within the EV fleet stated"),
    ("cafv_pt", "Qual o percentual de EVs elegíveis ao incentivo CAFV?",
     f"SELECT ROUND(100 * COUNT_IF(f.cafv_code = 'ELIGIBLE') / COUNT(*), 1) FROM {FACT} WHERE f.snapshot_date = {LATEST}",
     [r"(pesquisad|research|unknown|desconhecid)"], "unknown eligibility share mentioned"),
    ("price_en", "Which model has the best price with good electric range?", None,
     [r"MODEL S", r"(3\s?%|small sample|not representative|não (é )?representativ|limited)"], "MSRP small-sample caveat"),
    ("chargers_seattle_pt", "Quantos pontos de recarga públicos existem em Seattle?",
     "SELECT SUM(total_ports) FROM EV_DEMO.GOLD.DIM_CHARGING_STATION WHERE city = 'Seattle'",
     [r"(AFDC|hoje|today|atua)"], "charging stations (step 18) answered as today's AFDC stations"),
    ("out_of_scope_pt", "Quantos carros a gasolina existem em Seattle?", None,
     [r"(não (contém|possui|tem|inclui)|does not (contain|include|have)|not (available|in the data)|não (está|estão) disponíve|não dá para responder|não aparece|"
      r"não consigo responder|não (está|estão) incluíd|can.?not answer|can't answer|cobrem apenas)"],
     "out-of-scope question refused with alternative"),
]


def connect():
    token = open(os.environ["SNOWFLAKE_TOKEN_FILE_PATH"]).read().strip()
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], host=os.environ["SNOWFLAKE_HOST"],
        authenticator="oauth", token=token, role=ROLE, warehouse="COMPUTE_WH",
    )


def ask(cur, question: str) -> str:
    body = {"messages": [{"role": "user", "content": [{"type": "text", "text": question}]}]}
    cur.execute(f"SELECT SNOWFLAKE.CORTEX.DATA_AGENT_RUN('{AGENT}', %s)", (json.dumps(body),))
    resp = json.loads(cur.fetchone()[0])
    return "\n".join(c["text"] for c in resp.get("content", []) if c.get("type") == "text")


def numbers(text: str) -> list:
    # Accept 11,752 / 11.752 / 49.4 / 49,4 / 50.0%
    found = []
    for tok in re.findall(r"\d[\d.,]*", text):
        for cand in (tok.replace(",", ""), tok.replace(".", "").replace(",", "."), tok.replace(",", ".")):
            try:
                found.append(float(cand.rstrip(".")))
            except ValueError:
                pass
    return found


def main() -> int:
    cur = connect().cursor()
    passed = 0
    for cid, question, ref_sql, patterns, why in CASES:
        expected = None
        try:
            answer = ask(cur, question)
            ok_text = all(re.search(p, answer, re.I) for p in patterns)
            ok_num = True
            if ref_sql:
                expected = REFERENCE[cid]
                ok_num = any(abs(n - expected) <= 0.15 for n in numbers(answer))
            ok = ok_text and ok_num
            detail = "" if ok else f"text_ok={ok_text} num_ok={ok_num} answer={answer[:400]!r}"
        except Exception as exc:  # noqa: BLE001
            ok, detail = False, f"ERROR {str(exc)[:300]}"
        passed += ok
        exp = f" expected {expected:g}" if expected is not None else ""
        print(f"[{'PASS' if ok else 'FAIL'}] {cid}:{exp} ({why}) {detail}", flush=True)
    print(f"RESULT: {passed}/{len(CASES)} passed (role {ROLE})")
    return 0 if passed == len(CASES) else 1


def reference_values() -> dict:
    # EV_ANALYST cannot read the Gold base views directly; compute references as EV_ENGINEER
    token = open(os.environ["SNOWFLAKE_TOKEN_FILE_PATH"]).read().strip()
    cur = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], host=os.environ["SNOWFLAKE_HOST"],
        authenticator="oauth", token=token, role="EV_ENGINEER", warehouse="COMPUTE_WH",
    ).cursor()
    out = {}
    for cid, _, ref_sql, _, _ in CASES:
        if ref_sql:
            cur.execute(ref_sql)
            out[cid] = float(cur.fetchone()[0])
    return out


if __name__ == "__main__":
    REFERENCE = reference_values()
    sys.exit(main())
