"""The UCI Bike Sharing hourly data, served one day at a time."""

from functools import lru_cache

import pandas as pd

from chaosml.config import DATA_PATH

TARGET = "cnt"
FEATURES = ["season", "mnth", "hr", "holiday", "weekday", "workingday",
            "weathersit", "temp", "atemp", "hum", "windspeed"]
# The columns every delivered batch must have (what the upstream system promises).
SCHEMA = ["dteday", "hr", "season", "mnth", "holiday", "weekday", "workingday",
          "weathersit", "temp", "atemp", "hum", "windspeed", "cnt"]
WEATHER = ["temp", "atemp", "hum", "windspeed"]


@lru_cache(maxsize=1)
def load() -> pd.DataFrame:
    df = pd.read_csv(DATA_PATH)
    return df[SCHEMA].copy()


def day(date: str) -> pd.DataFrame:
    """The clean, true data for one day (what the source should deliver)."""
    df = load()
    return df[df["dteday"] == date].reset_index(drop=True)


def days_between(start: str, end: str) -> pd.DataFrame:
    df = load()
    return df[(df["dteday"] >= start) & (df["dteday"] <= end)].reset_index(drop=True)


def all_days() -> list[str]:
    return sorted(load()["dteday"].unique())
