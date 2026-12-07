"""Data validation: the checks a batch must pass before the pipeline learns from it.

Thresholds were measured on the real data (see README, "How the thresholds were set")
so that clean days pass and injected faults do not.
"""

import numpy as np
import pandas as pd

from chaosml import data as D
from chaosml.config import LABEL_MIN_CORRELATION

RANGES = {
    "temp": (0, 1), "atemp": (0, 1), "hum": (0, 1), "windspeed": (0, 1),
    "hr": (0, 23), "weathersit": (1, 4), "season": (1, 4), "mnth": (1, 12),
    "weekday": (0, 6), "holiday": (0, 1), "workingday": (0, 1), "cnt": (0, 10_000),
}
STUCK_MIN_HOURS = 20     # a value frozen for 20+ hours means a stuck sensor

# Errors that are really in the published UCI dataset (found by the frozen-sensor check).
# Used only to label the scoreboard correctly: catching these is a true positive, not a false alarm.
KNOWN_REAL_DATA_ERRORS = {
    "2011-03-10": "humidity recorded as 0% all day, on a rainy day",
    "2011-09-06": "temperature and feels-like temperature frozen all day",
    "2012-08-17": "feels-like temperature frozen at 0.2424 while the temperature is 0.62 to 0.68",
    "2012-12-29": "feels-like temperature frozen at 0.2424 all day",
}


def check_schema(df: pd.DataFrame) -> list[str]:
    missing = [c for c in D.SCHEMA if c not in df.columns]
    unexpected = [c for c in df.columns if c not in D.SCHEMA]
    problems = []
    if missing:
        problems.append(f"missing columns: {', '.join(missing)}")
    if unexpected:
        problems.append(f"unexpected columns: {', '.join(unexpected)}")
    return problems


def check_values(df: pd.DataFrame) -> list[str]:
    problems = []
    nulls = df[D.SCHEMA].isna().sum()
    if nulls.any():
        problems.append("empty cells in " + ", ".join(f"{c} ({n})" for c, n in nulls[nulls > 0].items()))
    for col, (lo, hi) in RANGES.items():
        bad = ((df[col] < lo) | (df[col] > hi)).sum()
        if bad:
            problems.append(f"{bad} rows with {col} outside [{lo}, {hi}]")
    return problems


def check_stuck_sensors(df: pd.DataFrame) -> list[str]:
    if len(df) < STUCK_MIN_HOURS:
        return []
    frozen = [c for c in ("temp", "atemp", "hum") if df[c].nunique() == 1]
    return [f"sensor frozen all day: {', '.join(frozen)}"] if frozen else []


def check_labels(df: pd.DataFrame, champion) -> tuple[list[str], float]:
    """Do the counts follow the hourly pattern the champion expects?

    Measured over all 666 clean days of the replay period: the correlation between
    a model's predictions and the real counts was never below 0.36. With counts
    shifted by 12 hours it was below 0.35 on all but 3 days. Hence the 0.35 threshold:
    no false alarms on real data, 99.5% of timezone bugs caught.
    """
    if len(df) < 12 or df["cnt"].std() == 0:
        return [], float("nan")
    pred = champion.predict(df[D.FEATURES])
    corr = float(np.corrcoef(pred, df["cnt"])[0, 1])
    if corr < LABEL_MIN_CORRELATION:
        return [f"counts do not follow the expected hourly pattern (correlation {corr:.2f})"], corr
    return [], corr


def validate(df: pd.DataFrame, champion) -> tuple[str | None, list[str], dict]:
    """Run the checks in order. Returns (failed check, problems, details)."""
    problems = check_schema(df)
    if problems:
        return "schema", problems, {}
    problems = check_values(df)
    if problems:
        return "values", problems, {}
    problems = check_stuck_sensors(df)
    if problems:
        return "stuck_sensor", problems, {}
    problems, corr = check_labels(df, champion)
    if problems:
        return "labels", problems, {"label_correlation": corr}
    return None, [], {"label_correlation": corr}
