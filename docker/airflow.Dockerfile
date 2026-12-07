# Airflow 3.4 with the ML libraries the pipeline tasks need.
FROM apache/airflow:3.4.0-python3.12
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
# Installing apache-airflow with the same version pins it, so pip cannot change it.
RUN pip install --no-cache-dir "apache-airflow==3.4.0" -r /tmp/requirements-airflow.txt
# The shared data lake. Created here so the volume is owned by the airflow user.
RUN mkdir -p /opt/airflow/lake
