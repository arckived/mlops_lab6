"""Paths and settings, overridable with environment variables (docker-compose sets them)."""

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_PATH = Path(os.getenv("CHAOS_DATA_PATH", ROOT / "data" / "hour.csv"))
LAKE_DIR = Path(os.getenv("CHAOS_LAKE_DIR", ROOT / "lake"))
MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", f"sqlite:///{ROOT / 'mlflow.db'}")

# The pipeline replays these days; earlier days seed the first model.
FIRST_DAY = "2011-03-01"
LAST_DAY = "2012-12-31"
SEED_START, SEED_END = "2011-01-01", "2011-02-28"

TRAIN_DAYS = 28                  # challengers train on the last 28 accepted days
MIN_IMPROVEMENT = 0.05           # challenger must be 5% better than the champion
ROLLBACK_RATIO = 1.5             # roll back if the champion is 1.5x worse than the last good model
LABEL_MIN_CORRELATION = 0.35     # labels must follow the champion's hourly pattern this closely
BAD_PRODUCTION_WAPE = 0.60       # audit: a production model above 60% error on clean data is "bad"

# Scenario: "defended" runs every defence; "undefended" turns them off for comparison.
SCENARIOS = ("defended", "undefended")


def lake(scenario: str) -> Path:
    path = LAKE_DIR / scenario
    for sub in ("landing", "accepted", "quarantine", "source"):
        (path / sub).mkdir(parents=True, exist_ok=True)
    return path


def model_name(scenario: str) -> str:
    return "bike-demand" if scenario == "defended" else f"bike-demand-{scenario}"
