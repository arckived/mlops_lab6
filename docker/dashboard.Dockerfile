# Streamlit resilience scoreboard. Reads the scoreboard database from the shared lake volume.
FROM python:3.12-slim
COPY requirements-dashboard.txt /tmp/requirements-dashboard.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dashboard.txt
WORKDIR /app
EXPOSE 8501
