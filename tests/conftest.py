"""Point everything at a throwaway folder before the pipeline code is imported."""

import os
import sys
import tempfile
from pathlib import Path

TMP = Path(tempfile.mkdtemp(prefix="chaos_tests_"))
os.environ.setdefault("CHAOS_LAKE_DIR", str(TMP / "lake"))
os.environ.setdefault("MLFLOW_TRACKING_URI", f"sqlite:///{TMP / 'mlflow.db'}")
os.environ.setdefault("AIRFLOW_HOME", str(TMP / "airflow"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
DAGS = Path(__file__).resolve().parents[1] / "dags"
os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(DAGS))
sys.path.insert(0, str(DAGS))
