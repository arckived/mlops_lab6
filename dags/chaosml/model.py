"""The demand model and its MLflow Model Registry handling.

Registry aliases:
    champion   the model serving predictions
    last_good  the most recent model that passed the promotion gate (rollback target)
    challenger the latest candidate
"""

import numpy as np
import pandas as pd
import mlflow
from mlflow.tracking import MlflowClient
from sklearn.compose import TransformedTargetRegressor
from sklearn.dummy import DummyRegressor
from sklearn.ensemble import HistGradientBoostingRegressor

from chaosml import data as D
from chaosml.config import MLFLOW_URI

EXPERIMENT = "chaos-pipeline"
# MLflow saves scikit-learn models with skops, which only loads classes it is told to trust.
# These are models trained by this pipeline, so trusting the gradient boosting tree class is safe.
TRUSTED_TYPES = ["sklearn.ensemble._hist_gradient_boosting.predictor.TreePredictor"]


def setup() -> MlflowClient:
    mlflow.set_tracking_uri(MLFLOW_URI)
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        mlflow.create_experiment(EXPERIMENT)
    mlflow.set_experiment(EXPERIMENT)
    return MlflowClient()


def train(df: pd.DataFrame, shuffle_target: bool = False, seed: int = 0):
    y = df[D.TARGET].to_numpy()
    if shuffle_target:   # the injected training bug
        y = np.random.default_rng(seed).permutation(y)
    model = TransformedTargetRegressor(
        regressor=HistGradientBoostingRegressor(max_iter=200, learning_rate=0.08, random_state=0),
        func=np.log1p, inverse_func=np.expm1)
    return model.fit(df[D.FEATURES], y)


def broken_model(df: pd.DataFrame):
    """What a bad deployment looks like: a model that ignores its inputs."""
    return DummyRegressor(strategy="constant", constant=1.0).fit(df[D.FEATURES], df[D.TARGET])


def wape(model, df: pd.DataFrame) -> float:
    """Total absolute error divided by total demand."""
    pred = np.clip(model.predict(df[D.FEATURES]), 0, None)
    y = df[D.TARGET].to_numpy()
    return float(np.abs(pred - y).sum() / max(y.sum(), 1))


def log_and_register(model, name: str, sample: pd.DataFrame, tags: dict) -> str:
    info = mlflow.sklearn.log_model(model, name="model", input_example=sample[D.FEATURES].head(3),
                                    skops_trusted_types=TRUSTED_TYPES)
    version = str(mlflow.register_model(info.model_uri, name).version)
    client = MlflowClient()
    for k, v in tags.items():
        client.set_model_version_tag(name, version, k, str(v))
    return version


def alias_version(name: str, alias: str) -> str | None:
    try:
        return str(MlflowClient().get_model_version_by_alias(name, alias).version)
    except Exception:
        return None


def load(name: str, alias_or_version: str):
    ref = f"models:/{name}@{alias_or_version}" if not alias_or_version.isdigit() \
        else f"models:/{name}/{alias_or_version}"
    return mlflow.sklearn.load_model(ref)


def set_alias(name: str, alias: str, version: str) -> None:
    MlflowClient().set_registered_model_alias(name, alias, version)
