# Headless run of ev_insights_app with streamlit.testing.AppTest against the real account.
# Usage (Cortex Code sandbox): python3 tests/test_streamlit_app.py [ROLE] [--cycle]
# Fails if any exception is rendered, for every snapshot in the selector.
# --cycle also clicks the live-demo buttons for real: Load March -> wait for the DAG ->
# Reset, and checks the button shown in each state (it loads and removes March/2023).
import os
import sys
import time
from pathlib import Path

import streamlit as st
from streamlit.testing.v1 import AppTest

APP = Path(__file__).resolve().parents[1] / "ev_insights_app" / "streamlit_app.py"
ARGS = [a for a in sys.argv[1:] if not a.startswith("--")]
ROLE = ARGS[0] if ARGS else "SYSADMIN"  # same role as the Workspace preview


def new_app() -> AppTest:
    at = AppTest.from_file(str(APP), default_timeout=180)
    token = Path(os.environ["SNOWFLAKE_TOKEN_FILE_PATH"]).read_text().strip()
    at.secrets["connections"] = {
        "snowflake": {
            "account": os.environ["SNOWFLAKE_ACCOUNT"],
            "host": os.environ["SNOWFLAKE_HOST"],
            "authenticator": "oauth",
            "token": token,
            "role": ROLE,
            "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        }
    }
    return at


def check(at: AppTest, label: str) -> bool:
    errors = [e.value for e in at.exception] + [e.value for e in at.error]
    tabs = [t.label for t in at.tabs]
    print(f"[{label}] tabs={tabs} metrics={len(at.metric)} dataframes={len(at.dataframe)} "
          f"warnings={len(at.warning)} errors={len(errors)}")
    for e in errors:
        print("   ERROR:", str(e)[:500])
    return not errors and len(tabs) == 8  # Ask, Lineage, tabs 2-7


def keys(at: AppTest) -> set:
    return {b.key for b in at.button if b.key}


def demo_cycle() -> bool:
    at = new_app().run()
    if "confirm_load" not in keys(at):
        print("[cycle] expected idle state with confirm_load, got", keys(at))
        return False
    t0 = time.time()
    at.button(key="confirm_load").click().run()
    ok = check(at, "after load click")
    # Poll like the app does until the reset button appears (DAG finished)
    for _ in range(18):
        if "confirm_reset" in keys(at):
            break
        time.sleep(10)
        st.cache_data.clear()  # app's poll clears the (process-global) cache the same way
        at = new_app().run()
    print(f"[cycle] loaded state after {time.time() - t0:.0f} s: {'confirm_reset' in keys(at)}")
    ok &= "confirm_reset" in keys(at) and check(at, "loaded") and "2023-03" in [
        str(o) for o in at.selectbox[0].options]
    at.button(key="confirm_reset").click().run()
    st.cache_data.clear()
    at = new_app().run()
    print("[cycle] idle again:", "confirm_load" in keys(at))
    return ok and "confirm_load" in keys(at) and check(at, "after reset")


def chat_conversation() -> bool:
    # Two turns through the Ask tab: the follow-up only makes sense with the first turn's context
    at = new_app().run()
    ok = len(at.button) > 0 and any(b.key and b.key.startswith("onboarding_") for b in at.button)
    print(f"[chat] onboarding buttons shown: {ok}")
    at.chat_input(key="ask_input").set_value("How many EVs are registered in King county?").run(timeout=240)
    first = at.session_state["chat"][-1]
    at.chat_input(key="ask_input").set_value("And in Snohomish?").run(timeout=240)
    second = at.session_state["chat"][-1]
    for label, msg, expected in (("turn 1", first, "11,752"), ("turn 2 (follow-up)", second, "2,422")):
        has = expected in msg["text"] or expected.replace(",", ".") in msg["text"]
        print(f"[chat] {label}: number={has} table={msg.get('table') is not None} "
              f"chart={msg.get('chart') is not None} sql={bool(msg.get('sql'))} | {msg['text'][:120]!r}")
        ok &= has and bool(msg.get("sql"))
    return ok and check(at, "after chat")


def cdc_views() -> bool:
    # Pipeline selector of Lineage, Operations and Data quality on "Charging stations (Openflow CDC)"
    at = new_app()
    for key in ("lineage_pipeline", "ops_pipeline", "dq_pipeline"):
        at.session_state[key] = "Charging stations (Openflow CDC)"
    at.run()
    subheaders = [h.value for h in at.subheader]
    ok = any("Live flow" in h for h in subheaders) and any("Postgres = Bronze" in h for h in subheaders)
    print(f"[cdc views] CDC sections rendered: {ok}")
    return ok and check(at, "cdc views")


def main() -> int:
    at = new_app().run()
    ok = check(at, "initial")
    ok &= chat_conversation()
    ok &= cdc_views()
    snaps = at.selectbox[0].options if at.selectbox else []
    for s in snaps:
        at.selectbox[0].select(s).run()
        ok &= check(at, f"snapshot {s}")
    if "--cycle" in sys.argv:
        ok &= demo_cycle()
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
