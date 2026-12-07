"""Resilience scoreboard for the chaos-tested pipeline.

Run with:  streamlit run dashboard/app.py   (with dags/ on PYTHONPATH)
"""

import json
import sqlite3

import altair as alt
import pandas as pd
import streamlit as st

from chaosml.chaos import FAULTS
from chaosml.config import LAKE_DIR

st.set_page_config(page_title="Chaos Scoreboard", page_icon="🐒", layout="wide")
DB = LAKE_DIR / "scoreboard.db"

OUTCOME_COLORS = {
    "caught": "#2a9d8f", "clean run": "#8ab17d", "missed": "#e76f51",
    "pipeline crashed": "#9d0208", "false alarm": "#e9c46a", "real data error caught": "#264653", "fault not reached": "#adb5bd",
}


@st.cache_data(ttl=10)
def load():
    if not DB.exists():
        return pd.DataFrame(), pd.DataFrame()
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    try:
        runs = pd.read_sql("SELECT * FROM runs ORDER BY started_at", conn)
        events = pd.read_sql("SELECT * FROM events ORDER BY ts", conn)
    finally:
        conn.close()
    runs["fault_title"] = runs["fault"].map(lambda f: FAULTS[f]["title"])
    runs["started"] = pd.to_datetime(runs["started_at"], unit="s")
    return runs, events


st.title("🐒 Chaos-Tested ML Pipeline: Resilience Scoreboard")
st.caption("Every run of the Airflow pipeline replays one day of bike rental data. A chaos monkey injects faults; "
           "the defended pipeline has to catch them. The undefended copy has the same code with its defences off.")

runs, events = load()
if st.button("Refresh"):
    st.cache_data.clear()
    st.rerun()
if runs.empty:
    st.info("No runs yet. Trigger `chaos_pipeline_defended` in Airflow (http://localhost:8080), "
            "or backfill a range of days: see the README.")
    st.stop()

scenarios = [s for s in ("defended", "undefended") if s in set(runs["scenario"])]
tab_score, tab_compare, tab_runs, tab_faults = st.tabs(
    ["Scoreboard", "Defended vs undefended", "Run log", "Fault catalogue"])

# ---------- Scoreboard ----------

with tab_score:
    for scenario in scenarios:
        r = runs[runs["scenario"] == scenario]
        # A fault that never took effect (for example a training bug on a quarantined day) is not counted.
        faulty = r[(r["fault"] != "none") & (r["outcome"] != "fault not reached")]
        st.subheader(f"{scenario.capitalize()} pipeline")
        c = st.columns(6)
        c[0].metric("Runs", len(r))
        c[1].metric("Faults injected", len(faulty))
        c[2].metric("Faults caught", f"{faulty['detected'].mean():.0%}" if len(faulty) else "-")
        c[3].metric("Crashed runs", int(r["crashed"].sum()))
        c[4].metric("Bad data kept", int(r["bad_data_accepted"].sum()),
                    help="Broken batches that went into the training data.")
        c[5].metric("Days with a bad model in production", int(r["bad_model_in_production"].sum()),
                    help="Checked against a reference model trained on clean data the pipeline never sees.")

    st.subheader("Every run")
    chart = alt.Chart(runs).mark_circle(size=160, opacity=0.9).encode(
        x=alt.X("data_date:O", title="Replayed day", axis=alt.Axis(labelAngle=-60)),
        y=alt.Y("scenario:N", title=None),
        color=alt.Color("outcome:N", scale=alt.Scale(domain=list(OUTCOME_COLORS),
                                                      range=list(OUTCOME_COLORS.values())),
                        legend=alt.Legend(orient="top", title=None)),
        tooltip=["scenario", "data_date", "fault_title", "outcome", "caught_by",
                 alt.Tooltip("production_wape:Q", format=".0%", title="production error")])
    st.altair_chart(chart, use_container_width=True)

    st.subheader("Model error in production")
    st.caption("Error of the serving model on the clean truth of the last 7 days, against a reference model "
               "trained on clean data. Points far above the reference line mean a bad model was serving.")
    err = runs.melt(id_vars=["scenario", "data_date"], value_vars=["production_wape", "reference_wape"],
                    var_name="model", value_name="error")
    err["model"] = err["model"].map({"production_wape": "model in production", "reference_wape": "clean reference"})
    lines = alt.Chart(err).mark_line(point=True).encode(
        x=alt.X("data_date:O", title=None, axis=alt.Axis(labelAngle=-60)),
        y=alt.Y("error:Q", title="WAPE", axis=alt.Axis(format="%")),
        color=alt.Color("model:N", legend=alt.Legend(orient="top", title=None)),
        strokeDash="scenario:N",
        tooltip=["scenario", "data_date", "model", alt.Tooltip("error:Q", format=".0%")])
    st.altair_chart(lines, use_container_width=True)

# ---------- Defended vs undefended ----------

with tab_compare:
    st.write("How each fault ended, per pipeline, over all runs so far.")
    faulty = runs[runs["fault"] != "none"]
    if faulty.empty:
        st.caption("No faults injected yet.")
    else:
        table = (faulty.groupby(["fault_title", "scenario"])
                 .agg(runs=("run_id", "count"), caught=("detected", "sum"), crashed=("crashed", "sum"),
                      bad_data=("bad_data_accepted", "sum"), bad_model=("bad_model_in_production", "sum"),
                      seconds=("recovery_seconds", "median"))
                 .reset_index())
        st.dataframe(table, hide_index=True, use_container_width=True, column_config={
            "fault_title": "Fault", "scenario": "Pipeline", "runs": "Runs", "caught": "Caught",
            "crashed": "Crashed", "bad_data": "Bad data kept", "bad_model": "Bad model serving",
            "seconds": st.column_config.NumberColumn("Median seconds to handle", format="%.0f"),
        })

# ---------- Run log ----------

with tab_runs:
    pick = st.multiselect("Pipeline", scenarios, default=scenarios)
    shown = runs[runs["scenario"].isin(pick)].sort_values("started_at", ascending=False)
    st.dataframe(shown[["scenario", "data_date", "fault_title", "outcome", "caught_by", "recovery_seconds",
                        "champion_version", "production_wape", "bad_model_in_production"]],
                 hide_index=True, use_container_width=True, column_config={
                     "scenario": "Pipeline", "data_date": "Day", "fault_title": "Fault", "outcome": "Outcome",
                     "caught_by": "Caught by",
                     "recovery_seconds": st.column_config.NumberColumn("Seconds to handle", format="%.0f"),
                     "champion_version": "Serving version",
                     "production_wape": st.column_config.NumberColumn("Production error", format="percent"),
                     "bad_model_in_production": st.column_config.CheckboxColumn("Bad model serving"),
                 })
    if not shown.empty:
        labels = {f"{r.scenario} | {r.data_date} | {r.fault_title} | {r.outcome}": r.run_id
                  for r in shown.itertuples()}
        choice = st.selectbox("Run details", list(labels))
        run = shown[shown["run_id"] == labels[choice]].iloc[0]
        ev = events[(events["run_id"] == run["run_id"]) & (events["scenario"] == run["scenario"])].copy()
        ev["seconds"] = (ev["ts"] - run["started_at"]).round(1)
        st.write(f"**Fault:** {FAULTS[run['fault']]['what']}  \n**Expected defence:** {FAULTS[run['fault']]['defence']}")
        st.dataframe(ev[["seconds", "stage", "kind", "message"]], hide_index=True, use_container_width=True,
                     column_config={"seconds": "Seconds into run", "stage": "Task", "kind": "Event",
                                    "message": "Details"})

# ---------- Fault catalogue ----------

with tab_faults:
    st.dataframe(pd.DataFrame([{"Fault": v["title"], "What breaks": v["what"], "Defence": v["defence"]}
                               for k, v in FAULTS.items() if k != "none"]),
                 hide_index=True, use_container_width=True)
    st.caption("Inject one on demand: in Airflow, open chaos_pipeline_defended, choose Trigger, "
               "and pick a value for the `fault` parameter.")
