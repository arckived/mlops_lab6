"""The chaos monkey: the faults it can inject and how each one is applied.

Each fault mimics something that really goes wrong in production ML pipelines.
The `defence` is the part of the pipeline that is supposed to stop it, and
`caught_by` is the event that proves the defence worked (see scoreboard.py).
"""

import hashlib
import json
import time

import numpy as np
import pandas as pd

from chaosml import data as D

FAULTS = {
    "none": {
        "title": "No fault",
        "what": "A normal day.",
        "defence": "-",
        "caught_by": None,
    },
    "source_outage": {
        "title": "Source outage",
        "what": "The upstream API fails the first 2 requests (connection refused).",
        "defence": "Retries with exponential backoff",
        "caught_by": "recovered_after_retry",
    },
    "late_arrival": {
        "title": "Late data",
        "what": "The day's file arrives 20 seconds late.",
        "defence": "Sensor waits for the file",
        "caught_by": "waited_for_late_data",
    },
    "missing_batch": {
        "title": "Missing data",
        "what": "The day's file never arrives.",
        "defence": "Sensor timeout, day skipped, champion keeps serving",
        "caught_by": "batch_missing",
    },
    "schema_change": {
        "title": "Schema change",
        "what": "Upstream renames 'temp' to 'temperature' and drops 'windspeed'.",
        "defence": "Schema check, batch quarantined",
        "caught_by": "quarantined:schema",
    },
    "corrupted_values": {
        "title": "Corrupted values",
        "what": "30% of rows get impossible values: humidity 1.7, negative counts, empty cells.",
        "defence": "Range and null checks, batch quarantined",
        "caught_by": "quarantined:values",
    },
    "stuck_sensor": {
        "title": "Stuck sensor",
        "what": "The temperature and humidity sensors freeze on one value all day.",
        "defence": "Frozen-sensor check, batch quarantined",
        "caught_by": "quarantined:stuck_sensor",
    },
    "label_shift": {
        "title": "Timezone bug in labels",
        "what": "Rental counts are shifted by 12 hours (night and day swapped).",
        "defence": "Label sanity check against the champion, batch quarantined",
        "caught_by": "quarantined:labels",
    },
    "training_bug": {
        "title": "Training bug",
        "what": "A code bug shuffles the target column before training.",
        "defence": "Promotion gate rejects the challenger",
        "caught_by": "challenger_rejected",
    },
    "bad_deploy": {
        "title": "Bad deployment",
        "what": "Someone points the 'champion' alias at a broken model.",
        "defence": "Live monitoring compares with the last good model and rolls back",
        "caught_by": "rolled_back",
    },
}

RANDOM_FAULTS = [f for f in FAULTS if f != "none"]


def choose_fault(data_date: str, rate: float, seed: int = 7) -> str:
    """Pick a fault for a day. Deterministic, so a replay is reproducible."""
    digest = hashlib.sha256(f"{seed}:{data_date}".encode()).hexdigest()
    rng = np.random.default_rng(int(digest[:12], 16))
    if rng.random() >= rate:
        return "none"
    return RANDOM_FAULTS[rng.integers(len(RANDOM_FAULTS))]


def corrupt_batch(df: pd.DataFrame, fault: str, seed: int = 0) -> pd.DataFrame:
    """Apply a data fault to the day's batch, as the broken upstream system would."""
    df = df.copy()
    rng = np.random.default_rng(seed)
    if fault == "schema_change":
        df = df.rename(columns={"temp": "temperature"}).drop(columns=["windspeed"])
    elif fault == "corrupted_values":
        rows = rng.choice(len(df), size=max(1, int(0.3 * len(df))), replace=False)
        df["hum"] = df["hum"].astype(float)
        df["cnt"] = df["cnt"].astype(float)
        df.loc[rows[0::3], "hum"] = 1.7
        df.loc[rows[1::3], "cnt"] = -5
        df.loc[rows[2::3], "atemp"] = np.nan
    elif fault == "stuck_sensor":
        df["temp"] = df["temp"].iloc[0]
        df["atemp"] = df["atemp"].iloc[0]
        df["hum"] = df["hum"].iloc[0]
    elif fault == "label_shift":
        df["cnt"] = np.roll(df["cnt"].to_numpy(), 12)
    return df


# ---------- Simulated upstream source ----------
# The "source" folder plays the upstream system. publish() puts the day's file
# there (possibly late, possibly broken); fetch() is the pipeline's API call.

def publish(source_dir, data_date: str, fault: str) -> None:
    """Deliver the day's batch to the source, applying the fault."""
    batch_file = source_dir / f"{data_date}.csv"
    meta_file = source_dir / f"{data_date}.json"
    for f in (batch_file, meta_file):
        f.unlink(missing_ok=True)
    if fault == "missing_batch":
        return
    seed = int(data_date.replace("-", ""))
    corrupt_batch(D.day(data_date), fault, seed).to_csv(batch_file, index=False)
    meta = {"available_at": time.time() + (20 if fault == "late_arrival" else 0),
            "failures_left": 2 if fault == "source_outage" else 0}
    meta_file.write_text(json.dumps(meta))


def is_available(source_dir, data_date: str) -> bool:
    meta_file = source_dir / f"{data_date}.json"
    if not meta_file.exists():
        return False
    return time.time() >= json.loads(meta_file.read_text())["available_at"]


def fetch(source_dir, data_date: str) -> pd.DataFrame:
    """The pipeline's call to the upstream API. Fails while an outage is active."""
    meta_file = source_dir / f"{data_date}.json"
    if not is_available(source_dir, data_date):
        raise FileNotFoundError(f"No batch delivered for {data_date} yet")
    meta = json.loads(meta_file.read_text())
    if meta["failures_left"] > 0:
        meta["failures_left"] -= 1
        meta_file.write_text(json.dumps(meta))
        raise ConnectionError("Source API refused the connection (injected outage)")
    return pd.read_csv(source_dir / f"{data_date}.csv")
