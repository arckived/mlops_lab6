"""Pipeline steps as plain functions. The Airflow DAG (dags/chaos_pipeline.py) wraps each in a task.

`ctx` is a small dict passed between steps: scenario, run_id, data_date, fault.
In the "undefended" scenario the defences are switched off, to show what each fault does
when nothing stops it.
"""

import time

import pandas as pd

from chaosml import chaos, checks, data as D, model as M, scoreboard as S
from chaosml.config import (FIRST_DAY, LAST_DAY, MIN_IMPROVEMENT, ROLLBACK_RATIO, SEED_END,
                            SEED_START, TRAIN_DAYS, lake, model_name)

CHAMPION, LAST_GOOD, CHALLENGER = "champion", "last_good", "challenger"


def defended(ctx) -> bool:
    return ctx["scenario"] == "defended"


def log(ctx, stage, kind, message=""):
    S.event(ctx["scenario"], ctx["run_id"], ctx["data_date"], stage, kind, message)


# ---------- 1. Plan: pick the day and the fault, make sure a champion exists ----------

def pick_day(scenario: str, requested: str, logical_date) -> str:
    if requested:
        return requested
    if logical_date is not None:
        day = logical_date.strftime("%Y-%m-%d")
        if FIRST_DAY <= day <= LAST_DAY:
            return day       # a scheduled or backfilled run: replay that calendar day
    # A manual run or a run "today": continue with the next day not processed yet.
    last = S.last_processed_day(scenario)
    if last is None:
        return FIRST_DAY
    days = D.all_days()
    return days[min(days.index(last) + 1, len(days) - 1)]


def bootstrap(scenario: str) -> None:
    """First run only: train the initial champion on clean January and February 2011."""
    name = model_name(scenario)
    if M.alias_version(name, CHAMPION):
        return
    accepted = lake(scenario) / "accepted"
    seed = D.days_between(SEED_START, SEED_END)
    for day, rows in seed.groupby("dteday"):
        rows.to_csv(accepted / f"{day}.csv", index=False)
    import mlflow
    with mlflow.start_run(run_name=f"{scenario} bootstrap"):
        mlflow.set_tags({"scenario": scenario, "step": "bootstrap"})
        version = M.log_and_register(M.train(seed), name, seed,
                                     {"trained_through": SEED_END, "scenario": scenario})
    M.set_alias(name, CHAMPION, version)
    M.set_alias(name, LAST_GOOD, version)


def plan(scenario, run_id, logical_date, params) -> dict:
    M.setup()
    data_date = pick_day(scenario, params.get("data_date") or "", logical_date)
    fault = params.get("fault") or "random"
    if fault == "random":
        fault = chaos.choose_fault(data_date, float(params.get("chaos_rate", 0.5)))
    ctx = {"scenario": scenario, "run_id": run_id, "data_date": data_date, "fault": fault,
           "started_at": time.time()}
    bootstrap(scenario)
    log(ctx, "plan", "planned", f"replaying {data_date}, injecting: {chaos.FAULTS[fault]['title']}")

    # The chaos monkey acts: on the upstream source, or on the model registry.
    chaos.publish(lake(scenario) / "source", data_date, fault)
    if fault == "bad_deploy":
        name = model_name(scenario)
        broken = M.broken_model(D.days_between(SEED_START, SEED_END))
        import mlflow
        with mlflow.start_run(run_name=f"chaos: broken model {data_date}"):
            mlflow.set_tags({"scenario": scenario, "step": "chaos", "fault": fault})
            version = M.log_and_register(broken, name, D.day(SEED_START),
                                         {"chaos": "broken model", "scenario": scenario})
        M.set_alias(name, CHAMPION, version)
        log(ctx, "plan", "fault_injected", f"champion alias now points at broken version {version}")
    return ctx


# ---------- 2. Monitor the model in production (before anything else changes) ----------

def recent_accepted(scenario: str, before: str, n: int) -> pd.DataFrame:
    folder = lake(scenario) / "accepted"
    files = sorted(f for f in folder.glob("*.csv") if f.stem < before)[-n:]
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True) if files else pd.DataFrame()


def monitor(ctx) -> None:
    """Compare the serving champion with the last good model on the latest accepted days."""
    M.setup()
    name = model_name(ctx["scenario"])
    champ_v, good_v = M.alias_version(name, CHAMPION), M.alias_version(name, LAST_GOOD)
    recent = recent_accepted(ctx["scenario"], ctx["data_date"], 3)
    recent = recent.dropna(subset=D.FEATURES + [D.TARGET]) if not recent.empty else recent
    if champ_v == good_v or recent.empty or not set(D.FEATURES) <= set(recent.columns):
        log(ctx, "monitor", "healthy", f"champion v{champ_v}")
        log(ctx, "monitor", "serving", champ_v)
        return
    champ_w = M.wape(M.load(name, CHAMPION), recent)
    good_w = M.wape(M.load(name, LAST_GOOD), recent)
    if defended(ctx) and champ_w > ROLLBACK_RATIO * good_w:
        M.set_alias(name, CHAMPION, good_v)
        log(ctx, "monitor", "rolled_back",
            f"champion v{champ_v} error {champ_w:.0%} vs last good v{good_v} {good_w:.0%}: rolled back to v{good_v}")
    else:
        log(ctx, "monitor", "healthy" if champ_w <= ROLLBACK_RATIO * good_w else "unhealthy_not_handled",
            f"champion v{champ_v} error {champ_w:.0%} vs last good v{good_v} {good_w:.0%}")
    # The model that serves today's predictions, after any rollback.
    log(ctx, "monitor", "serving", M.alias_version(name, CHAMPION))


# ---------- 3. Wait for and fetch the day's batch ----------

MAX_WAIT_SECONDS = 45


def batch_ready(ctx) -> bool:
    """Sensor check. Returns True when the file is there; raises SkipDay if it never comes."""
    source = lake(ctx["scenario"]) / "source"
    if chaos.is_available(source, ctx["data_date"]):
        waited = time.time() - ctx.get("wait_started", time.time())
        if ctx.get("wait_started") and waited > 1:
            log(ctx, "wait", "waited_for_late_data", f"file arrived after waiting {waited:.0f}s")
        return True
    if not defended(ctx):
        return True   # no sensor: go ahead and fetch immediately, whatever is there
    if "wait_started" not in ctx:
        ctx["wait_started"] = time.time()
        log(ctx, "wait", "waiting", "file not there yet, waiting")
    if time.time() - ctx["wait_started"] > MAX_WAIT_SECONDS:
        log(ctx, "wait", "batch_missing", f"no file after {MAX_WAIT_SECONDS}s: day skipped, champion keeps serving")
        raise SkipDay("batch never arrived")
    return False


class SkipDay(Exception):
    pass


def ingest(ctx, attempt: int) -> None:
    source = lake(ctx["scenario"]) / "source"
    df = chaos.fetch(source, ctx["data_date"])     # raises during an injected outage
    df.to_csv(lake(ctx["scenario"]) / "landing" / f"{ctx['data_date']}.csv", index=False)
    if attempt > 1:
        log(ctx, "ingest", "recovered_after_retry", f"source answered on attempt {attempt}")
    else:
        log(ctx, "ingest", "ingested", f"{len(df)} rows")


# ---------- 4. Validate, then accept or quarantine ----------

def validate(ctx) -> str:
    """Returns 'accept' or 'quarantine'."""
    df = pd.read_csv(lake(ctx["scenario"]) / "landing" / f"{ctx['data_date']}.csv")
    if not defended(ctx):
        log(ctx, "validate", "not_validated", "no checks in the undefended pipeline")
        return "accept"
    champion = M.load(model_name(ctx["scenario"]), CHAMPION)
    failed, problems, details = checks.validate(df, champion)
    if failed:
        ctx["quarantine_reason"] = f"{failed}: {'; '.join(problems)}"
        log(ctx, "validate", f"quarantined:{failed}", "; ".join(problems))
        return "quarantine"
    log(ctx, "validate", "passed", f"label correlation {details.get('label_correlation', float('nan')):.2f}")
    return "accept"


def quarantine(ctx) -> None:
    src = lake(ctx["scenario"]) / "landing" / f"{ctx['data_date']}.csv"
    src.replace(lake(ctx["scenario"]) / "quarantine" / src.name)


def accept(ctx) -> None:
    src = lake(ctx["scenario"]) / "landing" / f"{ctx['data_date']}.csv"
    src.replace(lake(ctx["scenario"]) / "accepted" / src.name)
    log(ctx, "accept", "accepted", "batch added to the training data")


# ---------- 5. Train a challenger, then gate it ----------

def train_challenger(ctx) -> str:
    import mlflow
    M.setup()
    name = model_name(ctx["scenario"])
    train_df = recent_accepted(ctx["scenario"], ctx["data_date"], TRAIN_DAYS)
    bug = ctx["fault"] == "training_bug"
    with mlflow.start_run(run_name=f"{ctx['scenario']} challenger {ctx['data_date']}"):
        mlflow.set_tags({"scenario": ctx["scenario"], "step": "train", "fault": ctx["fault"]})
        mlflow.log_params({"data_date": ctx["data_date"], "train_rows": len(train_df), "train_days": TRAIN_DAYS})
        challenger = M.train(train_df, shuffle_target=bug)
        version = M.log_and_register(challenger, name, train_df,
                                     {"trained_through": train_df["dteday"].max(), "scenario": ctx["scenario"]})
    M.set_alias(name, CHALLENGER, version)
    log(ctx, "train", "challenger_trained", f"v{version} on {len(train_df)} rows" + (" (with the training bug)" if bug else ""))
    return version


def gate(ctx, challenger_version: str) -> None:
    import mlflow
    M.setup()
    name = model_name(ctx["scenario"])
    today = pd.read_csv(lake(ctx["scenario"]) / "accepted" / f"{ctx['data_date']}.csv")
    champ_v = M.alias_version(name, CHAMPION)
    champ_w = M.wape(M.load(name, CHAMPION), today)
    chall_w = M.wape(M.load(name, challenger_version), today)
    promote = (not defended(ctx)) or chall_w <= champ_w * (1 - MIN_IMPROVEMENT)
    with mlflow.start_run(run_name=f"{ctx['scenario']} gate {ctx['data_date']}"):
        mlflow.set_tags({"scenario": ctx["scenario"], "step": "gate", "fault": ctx["fault"],
                         "promoted": str(promote)})
        mlflow.log_metrics({"champion_wape": champ_w, "challenger_wape": chall_w})
    if promote:
        M.set_alias(name, CHAMPION, challenger_version)
        M.set_alias(name, LAST_GOOD, challenger_version)
        log(ctx, "gate", "promoted", f"v{challenger_version} error {chall_w:.0%} vs champion v{champ_v} {champ_w:.0%}")
    else:
        log(ctx, "gate", "challenger_rejected",
            f"v{challenger_version} error {chall_w:.0%} vs champion v{champ_v} {champ_w:.0%}: kept v{champ_v}")


# ---------- 6. Audit: score the run ----------

def audit(ctx) -> dict:
    """Decide what happened, check the production model on clean data, save the scoreboard row."""
    M.setup()
    name = model_name(ctx["scenario"])
    ev = S.events(ctx["scenario"], ctx["run_id"])
    kinds = list(ev["kind"])
    fault = ctx["fault"]
    expected = chaos.FAULTS[fault]["caught_by"]
    caught = [k for k in kinds if expected and k == expected]
    # A run is finished only if it reached an end state; anything else means a task crashed.
    finished = (any(k in kinds for k in ("promoted", "challenger_rejected", "batch_missing"))
                or any(k.startswith("quarantined") for k in kinds))
    crashed = not finished
    data_faults = {"schema_change", "corrupted_values", "stuck_sensor", "label_shift"}
    bad_data_accepted = fault in data_faults and "accepted" in kinds

    if fault == "none":
        if any(k.startswith("quarantined") for k in kinds):
            outcome = ("real data error caught" if ctx["data_date"] in checks.KNOWN_REAL_DATA_ERRORS
                       else "false alarm")
        elif crashed:
            outcome = "pipeline crashed"
        else:
            outcome = "clean run"
    elif caught:
        outcome = "caught"
    elif fault == "training_bug" and "challenger_trained" not in kinds and not crashed:
        # The batch was quarantined or skipped first, so no model was trained and the bug never ran.
        outcome = "fault not reached"
    elif crashed:
        outcome = "pipeline crashed"
    else:
        outcome = "missed"

    catch_time = ev.loc[ev["kind"] == expected, "ts"].min() if caught else None
    recovery = float(catch_time - ctx["started_at"]) if catch_time is not None else None

    # Is the model in production any good? Compare it, on the clean truth of the last 7 days,
    # with a reference model trained on clean data. This uses data the pipeline never sees.
    days = D.all_days()
    i = days.index(ctx["data_date"])
    window = D.load()[D.load()["dteday"].isin(days[max(0, i - 6): i + 1])]
    ref_train = D.load()[D.load()["dteday"].isin(days[max(0, i - 6 - TRAIN_DAYS): max(0, i - 6)])]
    # Judge the model that actually served this day's predictions (recorded by monitor),
    # not whatever the champion is at the end of the run.
    served = ev.loc[ev["kind"] == "serving", "message"]
    champ_v = served.iloc[-1] if len(served) else M.alias_version(name, CHAMPION)
    prod_w = M.wape(M.load(name, champ_v), window)
    ref_w = M.wape(M.train(ref_train), window)
    bad = prod_w > 1.5 * ref_w + 0.05

    row = {
        "scenario": ctx["scenario"], "run_id": ctx["run_id"], "data_date": ctx["data_date"],
        "fault": fault, "started_at": ctx["started_at"], "finished_at": time.time(),
        "outcome": outcome, "detected": int(bool(caught)),
        "caught_by": chaos.FAULTS[fault]["defence"] if caught else "",
        "recovery_seconds": recovery, "champion_version": champ_v,
        "production_wape": prod_w, "reference_wape": ref_w, "bad_model_in_production": int(bad),
        "bad_data_accepted": int(bad_data_accepted), "crashed": int(crashed),
        "details": {"events": kinds},
    }
    S.save_run(row)
    return row
