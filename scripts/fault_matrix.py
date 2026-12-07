"""Test every fault in isolation against both pipelines and write docs/fault_matrix.md.

For each (pipeline, fault) pair, in a fresh lake and MLflow database:
    day 1  2011-03-01  no fault
    day 2  2011-03-02  the fault
    day 3  2011-03-03  no fault (shows damage that only appears later)

Runs the real Airflow DAGs in-process with dag.test(). Takes about 10 minutes.

    python scripts/fault_matrix.py
"""

import json
import os
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAYS = ["2011-03-01", "2011-03-02", "2011-03-03"]


def worker(scenario: str, fault: str) -> None:
    """Runs inside a subprocess with its own Airflow home, lake and MLflow database."""
    import logging
    logging.disable(logging.CRITICAL)
    sys.path.insert(0, str(ROOT / "dags"))
    import chaos_pipeline as cp
    from chaosml import scoreboard as S
    dag = cp.defended_dag if scenario == "defended" else cp.undefended_dag
    for day, f in zip(DAYS, ["none", fault, "none"]):
        dag.test(run_conf={"fault": f, "data_date": day})
    rows = S.runs(scenario).to_dict("records")
    print("RESULT " + json.dumps(rows, default=str))


def run_one(scenario: str, fault: str) -> dict:
    tmp = Path(tempfile.mkdtemp(prefix=f"chaos_{scenario}_{fault}_"))
    env = {**os.environ,
           "AIRFLOW_HOME": str(tmp / "airflow"),
           "AIRFLOW__CORE__DAGS_FOLDER": str(ROOT / "dags"),
           "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
           "CHAOS_LAKE_DIR": str(tmp / "lake"),
           "MLFLOW_TRACKING_URI": f"sqlite:///{tmp / 'mlflow.db'}",
           "MLFLOW_DISABLE_AGENT_HINT": "1",
           "PYTHONPATH": str(ROOT / "dags"),
           "PYTHONWARNINGS": "ignore",
           # Several workers run at once: one thread each, or the model training threads fight
           # over the CPU cores and everything slows to a crawl.
           "OMP_NUM_THREADS": "1"}
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], env=env,
                   capture_output=True, check=True)
    out = subprocess.run([sys.executable, __file__, "--worker", scenario, fault], env=env,
                         capture_output=True, text=True)
    line = next((l for l in out.stdout.splitlines() if l.startswith("RESULT ")), None)
    if line is None:
        raise RuntimeError(f"{scenario}/{fault} failed:\n{out.stdout[-2000:]}\n{out.stderr[-2000:]}")
    rows = json.loads(line[len("RESULT "):])
    by_day = {r["data_date"]: r for r in rows}
    fault_day, next_day = by_day[DAYS[1]], by_day[DAYS[2]]
    print(f"done: {scenario:10} {fault}", flush=True)
    return {
        "scenario": scenario, "fault": fault,
        "outcome": fault_day["outcome"], "caught_by": fault_day["caught_by"],
        "seconds_to_handle": fault_day["recovery_seconds"],
        "crashed": bool(fault_day["crashed"]),
        "bad_data_accepted": bool(fault_day["bad_data_accepted"]),
        "next_day_crashed": bool(next_day["crashed"]),
        "bad_model_after": bool(fault_day["bad_model_in_production"] or next_day["bad_model_in_production"]),
    }


def main():
    sys.path.insert(0, str(ROOT / "dags"))
    from chaosml.chaos import FAULTS
    faults = [f for f in FAULTS if f != "none"]
    jobs = [(s, f) for f in faults for s in ("defended", "undefended")]
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda j: run_one(*j), jobs))

    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "docs" / "fault_matrix.json").write_text(json.dumps(results, indent=2))
    yes = lambda b: "**yes**" if b else "no"
    lines = ["| Fault | Pipeline | Result on the fault day | Handled by | Crashed | Bad data kept | "
             "Crashed next day | Bad model in production |",
             "|---|---|---|---|---|---|---|---|"]
    for r in results:
        t = f" in {r['seconds_to_handle']:.0f}s" if r["seconds_to_handle"] else ""
        lines.append(f"| {FAULTS[r['fault']]['title']} | {r['scenario']} | {r['outcome']}{t} | "
                     f"{r['caught_by'] or '-'} | {yes(r['crashed'])} | {yes(r['bad_data_accepted'])} | "
                     f"{yes(r['next_day_crashed'])} | {yes(r['bad_model_after'])} |")
    table = "\n".join(lines)
    (ROOT / "docs" / "fault_matrix.md").write_text(table + "\n")
    print(table)


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--worker":
        worker(sys.argv[2], sys.argv[3])
    else:
        main()
