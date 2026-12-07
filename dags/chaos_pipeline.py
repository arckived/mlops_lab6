"""Chaos-tested ML pipeline.

Two DAGs are built from the same code:

    chaos_pipeline_defended    every defence on
    chaos_pipeline_undefended  defences off (no retries, no sensor, no checks, no gate,
                               no rollback), to show what each fault does unchecked

Each run replays one day of the Bike Sharing data. Before the run, the chaos monkey
may inject one fault. Trigger a run with a chosen fault from the Airflow UI
("Trigger DAG" with the `fault` parameter), or replay a range of days:

    airflow backfill create --dag-id chaos_pipeline_defended \
        --from-date 2011-03-01 --to-date 2011-03-31 --max-active-runs 1
"""

from datetime import datetime, timedelta

from airflow.sdk import Param, PokeReturnValue, TriggerRule, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from chaosml import pipeline as P
from chaosml.chaos import FAULTS


def build(scenario: str):
    is_defended = scenario == "defended"

    @dag(
        dag_id=f"chaos_pipeline_{scenario}",
        description=("Daily ML pipeline with fault injection and every defence on" if is_defended
                     else "The same pipeline with its defences switched off"),
        schedule="@daily",
        start_date=datetime(2011, 3, 1),
        catchup=False,
        max_active_runs=1,
        tags=["chaos", scenario],
        params={
            "fault": Param("random", enum=["random", *FAULTS],
                           description="Fault to inject. 'random' lets the chaos monkey decide."),
            "chaos_rate": Param(0.5, type="number", minimum=0, maximum=1,
                                description="With 'random': share of days that get a fault."),
            "data_date": Param("", type="string",
                               description="Day to replay (YYYY-MM-DD). Empty: the run's date, "
                                           "or the next unprocessed day."),
        },
        doc_md=__doc__,
    )
    def chaos_pipeline():

        @task
        def plan() -> dict:
            c = get_current_context()
            return P.plan(scenario, c["run_id"], c.get("logical_date"), dict(c["params"]))

        @task
        def monitor_production(ctx: dict) -> dict:
            P.monitor(ctx)
            return ctx

        if is_defended:
            @task.sensor(poke_interval=5, timeout=120, mode="poke")
            def wait_for_batch(ctx: dict) -> PokeReturnValue:
                try:
                    return PokeReturnValue(is_done=P.batch_ready(ctx), xcom_value=ctx)
                except P.SkipDay as e:
                    raise AirflowSkipException(str(e))
        else:
            @task
            def wait_for_batch(ctx: dict) -> dict:
                P.batch_ready(ctx)
                return ctx

        @task(retries=3 if is_defended else 0, retry_delay=timedelta(seconds=3),
              retry_exponential_backoff=True)
        def ingest(ctx: dict) -> dict:
            P.ingest(ctx, attempt=get_current_context()["ti"].try_number)
            return ctx

        @task.branch
        def validate(ctx: dict) -> str:
            return "accept_batch" if P.validate(ctx) == "accept" else "quarantine_batch"

        @task
        def quarantine_batch(ctx: dict) -> None:
            P.quarantine(ctx)

        @task
        def accept_batch(ctx: dict) -> dict:
            P.accept(ctx)
            return ctx

        @task
        def train_challenger(ctx: dict) -> str:
            return P.train_challenger(ctx)

        @task
        def promotion_gate(ctx: dict, version: str) -> None:
            P.gate(ctx, version)

        @task(trigger_rule=TriggerRule.ALL_DONE)
        def audit(ctx: dict) -> dict:
            row = P.audit(ctx)
            if row["crashed"]:
                # Recorded on the scoreboard; also fail the run so it shows red in Airflow.
                raise AirflowFailException(f"Pipeline crashed while handling fault '{ctx['fault']}'")
            return row

        ctx = plan()
        checked = monitor_production(ctx)
        ready = wait_for_batch(checked)
        landed = ingest(ready)
        decision = validate(landed)
        quarantined = quarantine_batch(landed)
        accepted = accept_batch(landed)
        decision >> [quarantined, accepted]
        version = train_challenger(accepted)
        gated = promotion_gate(accepted, version)
        [quarantined, gated] >> audit(ctx)

    return chaos_pipeline()


defended_dag = build("defended")
undefended_dag = build("undefended")
