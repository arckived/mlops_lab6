# MLflow tracking server and model registry.
FROM python:3.12-slim
RUN pip install --no-cache-dir mlflow==3.18.0
WORKDIR /mlflow
EXPOSE 5000
