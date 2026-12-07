"""The Airflow DAGs load, and real runs with dag.test() handle faults as expected."""

import subprocess
import sys

import pytest


@pytest.fixture(scope="module")
def dags():
    subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)
    import chaos_pipeline
    return chaos_pipeline


def test_two_dags_with_the_same_tasks(dags):
    d, u = dags.defended_dag, dags.undefended_dag
    assert d.dag_id == "chaos_pipeline_defended" and u.dag_id == "chaos_pipeline_undefended"
    expected = {"plan", "monitor_production", "wait_for_batch", "ingest", "validate", "quarantine_batch",
                "accept_batch", "train_challenger", "promotion_gate", "audit"}
    assert set(d.task_ids) == expected == set(u.task_ids)
    assert d.get_task("ingest").retries == 3 and u.get_task("ingest").retries == 0
    assert d.max_active_runs == 1


def last_run(scenario):
    from chaosml import scoreboard as S
    return S.runs(scenario).iloc[-1]


def test_defended_pipeline_quarantines_a_schema_change(dags):
    dags.defended_dag.test(run_conf={"fault": "none", "data_date": "2011-03-01"})
    assert last_run("defended")["outcome"] == "clean run"
    dags.defended_dag.test(run_conf={"fault": "schema_change", "data_date": "2011-03-02"})
    row = last_run("defended")
    assert row["outcome"] == "caught" and not row["crashed"] and not row["bad_data_accepted"]


def test_defended_pipeline_rolls_back_a_bad_deploy(dags):
    dags.defended_dag.test(run_conf={"fault": "bad_deploy", "data_date": "2011-03-03"})
    row = last_run("defended")
    assert row["outcome"] == "caught" and not row["bad_model_in_production"]


def test_undefended_pipeline_crashes_on_an_outage(dags):
    dags.undefended_dag.test(run_conf={"fault": "none", "data_date": "2011-03-01"})
    run = dags.undefended_dag.test(run_conf={"fault": "source_outage", "data_date": "2011-03-02"})
    assert run.state == "failed"
    assert last_run("undefended")["outcome"] == "pipeline crashed"


def test_undefended_pipeline_serves_a_bad_deploy(dags):
    """Without monitoring, the broken model serves the whole day, even if a retrain replaces it later."""
    dags.undefended_dag.test(run_conf={"fault": "bad_deploy", "data_date": "2011-03-03"})
    row = last_run("undefended")
    assert row["bad_model_in_production"] and row["outcome"] == "missed"
