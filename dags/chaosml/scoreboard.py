"""The resilience scoreboard: a small SQLite database the pipeline writes and the dashboard reads.

Every task records events. At the end of each run, the audit task turns the
events into one row per run: what was broken, whether it was caught, by which
defence, how long recovery took, and whether a bad model reached production.
"""

import json
import sqlite3
import time
from contextlib import contextmanager

import pandas as pd

from chaosml.config import LAKE_DIR

DB_PATH = LAKE_DIR / "scoreboard.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    scenario TEXT, run_id TEXT, data_date TEXT, ts REAL, stage TEXT, kind TEXT, message TEXT
);
CREATE TABLE IF NOT EXISTS runs (
    scenario TEXT, run_id TEXT, data_date TEXT, fault TEXT, started_at REAL, finished_at REAL,
    outcome TEXT, detected INTEGER, caught_by TEXT, recovery_seconds REAL,
    champion_version TEXT, production_wape REAL, reference_wape REAL,
    bad_model_in_production INTEGER, bad_data_accepted INTEGER, crashed INTEGER, details TEXT,
    PRIMARY KEY (scenario, run_id)
);
"""


@contextmanager
def connect():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    try:
        conn.executescript(SCHEMA)
        yield conn
        conn.commit()
    finally:
        conn.close()


def event(scenario, run_id, data_date, stage, kind, message="") -> None:
    with connect() as c:
        c.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?)",
                  (scenario, run_id, data_date, time.time(), stage, kind, message))


def events(scenario, run_id) -> pd.DataFrame:
    with connect() as c:
        return pd.read_sql("SELECT * FROM events WHERE scenario = ? AND run_id = ? ORDER BY ts",
                           c, params=(scenario, run_id))


def save_run(row: dict) -> None:
    row = {**row, "details": json.dumps(row.get("details", {}))}
    cols = ", ".join(row)
    marks = ", ".join("?" for _ in row)
    with connect() as c:
        c.execute(f"INSERT OR REPLACE INTO runs ({cols}) VALUES ({marks})", tuple(row.values()))


def runs(scenario: str | None = None) -> pd.DataFrame:
    with connect() as c:
        if scenario:
            return pd.read_sql("SELECT * FROM runs WHERE scenario = ? ORDER BY data_date, started_at",
                               c, params=(scenario,))
        return pd.read_sql("SELECT * FROM runs ORDER BY scenario, data_date, started_at", c)


def last_processed_day(scenario: str) -> str | None:
    with connect() as c:
        row = c.execute("SELECT MAX(data_date) FROM runs WHERE scenario = ?", (scenario,)).fetchone()
    return row[0] if row else None
