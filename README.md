# Chaos-Tested ML Pipeline: Airflow Lab

Most ML pipelines are only tested on the happy path. This one is **attacked on purpose**. Before each run, a
chaos monkey can break something: the data source goes down, the file arrives late or never, a column gets renamed,
values get corrupted, a sensor freezes, labels get shifted by a timezone bug, the training code shuffles the target,
or someone deploys a broken model. The pipeline has to **notice and recover by itself**, and a scoreboard records
whether it did and whether a bad model ever reached production.

The same pipeline runs a second time with its **defences switched off**, so every fault can be compared:
what happens with the defences, and what happens without them.

Built for the Airflow lab
([raminmohammadi/MLOps, Airflow_Labs](https://github.com/raminmohammadi/MLOps/tree/main/Labs/Airflow_Labs)).

## Results

Every fault tested on its own against both pipelines, each in a fresh setup: a clean day, the fault day, then a clean
day to catch damage that shows up later (`python scripts/fault_matrix.py`).

| | Defended | Undefended |
|---|---|---|
| Faults caught | **9 of 9** | 0 of 9 |
| Runs crashed | **0** | 4 |
| Broken batches kept in the training data | **0** | 5 |
| Bad models served to users | **0** | 2 |

| Fault | Pipeline | Result on the fault day | Handled by | Crashed | Bad data kept | Crashed next day | Bad model in production |
|---|---|---|---|---|---|---|---|
| Source outage | defended | caught in 14s | Retries with exponential backoff | no | no | no | no |
| Source outage | undefended | pipeline crashed | - | **yes** | no | no | no |
| Late data | defended | caught in 21s | Sensor waits for the file | no | no | no | no |
| Late data | undefended | pipeline crashed | - | **yes** | no | no | no |
| Missing data | defended | caught in 46s | Sensor timeout, day skipped, champion keeps serving | no | no | no | no |
| Missing data | undefended | pipeline crashed | - | **yes** | no | no | no |
| Schema change | defended | caught in 2s | Schema check, batch quarantined | no | no | no | no |
| Schema change | undefended | pipeline crashed | - | **yes** | **yes** | no | no |
| Corrupted values | defended | caught in 2s | Range and null checks, batch quarantined | no | no | no | no |
| Corrupted values | undefended | missed | - | no | **yes** | **yes** | no |
| Stuck sensor | defended | caught in 2s | Frozen-sensor check, batch quarantined | no | no | no | no |
| Stuck sensor | undefended | missed | - | no | **yes** | no | no |
| Timezone bug in labels | defended | caught in 2s | Label sanity check against the champion, batch quarantined | no | no | no | no |
| Timezone bug in labels | undefended | missed | - | no | **yes** | no | no |
| Training bug | defended | caught in 9s | Promotion gate rejects the challenger | no | no | no | no |
| Training bug | undefended | missed | - | no | no | no | **yes** |
| Bad deployment | defended | caught in 6s | Live monitoring compares with the last good model and rolls back | no | no | no | no |
| Bad deployment | undefended | missed | - | no | no | no | **yes** |

### The same comparison through the real Airflow scheduler
A two-week backfill (1 to 14 March 2011) in Docker, with random faults on about half of the days. Both pipelines
get the same faults on the same days:

| | Defended | Undefended |
|---|---|---|
| Faults caught | **6 of 6** (a 7th, a training bug, never ran because that day's batch was quarantined) | 0 of 7 |
| Runs crashed | **0** | 3 |
| Broken batches kept | **0** | 2 |
| Days a bad model served users | **0** | 3 |

The scoreboard on a MacBook, during the first days of that backfill. On 2 March both pipelines got the same fault:
the defended one caught it (teal), the undefended one crashed (dark red).

![Scoreboard](docs/scoreboard.png)

Airflow running the backfill, with every component healthy.

![Airflow home](docs/airflow_home.png)

A defended run where a stuck sensor was caught: `validate` sent the batch to `quarantine_batch`, so training and
promotion were skipped and the champion kept serving.

![Airflow graph](docs/airflow_graph.png)

The MLflow Model Registry: `champion` serves, `last_good` is the rollback target, `challenger` is the latest candidate.

![MLflow registry](docs/mlflow_registry.png)

## The pipeline

Every run replays one day of the UCI Bike Sharing data (hourly rentals in Washington DC, 2011 to 2012), as if the
day's data had just been delivered by an upstream system.

```
plan ─▶ monitor_production ─▶ wait_for_batch ─▶ ingest ─▶ validate ─┬─▶ quarantine_batch ───────────────────────┐
                                                                    └─▶ accept_batch ─▶ train_challenger ─▶ promotion_gate ─┴─▶ audit
```

| Task | What it does | Defence it provides |
|---|---|---|
| `plan` | Picks the day to replay and the fault to inject. Trains the first champion on the first run. | |
| `monitor_production` | Compares the serving champion with the last good model on the latest accepted days | **Rollback** if the champion is 1.5x worse |
| `wait_for_batch` | Airflow **sensor** that waits for the day's file | **Waits** for late data; **skips the day** after 45 s |
| `ingest` | Calls the source API | **3 retries with exponential backoff** |
| `validate` | Airflow **branch**: schema, value ranges and nulls, frozen sensors, label sanity | **Quarantines** bad batches |
| `accept_batch` | Adds the batch to the training data | |
| `train_challenger` | Trains on the last 28 accepted days, logs and registers the model in MLflow | |
| `promotion_gate` | Challenger must be 5% better than the champion on today's data | **Rejects** bad models |
| `audit` | Runs even if tasks failed (`trigger_rule=all_done`); scores the run | Fails the Airflow run if the pipeline crashed |

The **undefended** DAG has the same tasks with no retries, no sensor, no validation, a gate that always promotes and
no rollback.

## The faults

| Fault | What breaks | Defence |
|---|---|---|
| Source outage | The source API refuses the first 2 requests | Retries with exponential backoff |
| Late data | The day's file arrives 20 seconds late | Sensor waits for the file |
| Missing data | The file never arrives | Sensor timeout: day skipped, champion keeps serving |
| Schema change | `temp` renamed to `temperature`, `windspeed` dropped | Schema check, batch quarantined |
| Corrupted values | 30% of rows: humidity 1.7, negative counts, empty cells | Range and null checks, batch quarantined |
| Stuck sensor | Temperature and humidity frozen on one value all day | Frozen sensor check, batch quarantined |
| Timezone bug in labels | Rental counts shifted by 12 hours | Label sanity check against the champion, batch quarantined |
| Training bug | A code bug shuffles the target before training | Promotion gate rejects the challenger |
| Bad deployment | The `champion` alias is pointed at a broken model | Live monitoring rolls back to `last_good` |

## How the pipeline is scored

The `audit` task writes one row per run to the scoreboard:

* **Outcome:** `caught`, `missed`, `pipeline crashed`, `clean run`, `false alarm`, `real data error caught`, or
  `fault not reached` (for example, a training bug on a day whose batch was quarantined, so no model was trained).
* **Crashed:** the run never reached an end state (promoted, rejected, quarantined or skipped).
* **Bad data kept:** a broken batch went into the training data. The damage often shows up days later.
* **Bad model in production:** the serving model is checked on the **clean truth** of the last 7 days, which the
  pipeline never sees, against a reference model trained on clean data. More than 1.5x worse counts as bad.

## Findings

### One bad batch can poison the pipeline for weeks
In the undefended pipeline, the corrupted batch (with negative rental counts) was accepted into the training data.
From then on **every training run crashed** with `Input y contains NaN`, because that batch stays in the 28-day
training window. One bad day breaks training for four weeks. The defended pipeline quarantines it before it can do
any damage.

### The checks found real errors in the public dataset
The frozen sensor check flagged 4 days of the **real** UCI data, with nothing injected:

| Day | Error in the published data |
|---|---|
| 2011-03-10 | Humidity recorded as 0% all day, on a rainy day |
| 2011-09-06 | Temperature and feels-like temperature frozen all day |
| 2012-08-17 | Feels-like temperature frozen at 0.2424 while the temperature is 0.62 to 0.68 |
| 2012-12-29 | Feels-like temperature frozen at the same 0.2424 all day |

The scoreboard reports these as `real data error caught`, not as false alarms.

### How the thresholds were set
Every check was tuned on the real data so that clean days pass. The label sanity check compares the day's counts with
the champion's predictions. Over all 666 clean days of the replay period:

| Correlation threshold | False alarms on clean days | Timezone bugs missed |
|---|---|---|
| 0.30 | 0 | 5 of 666 |
| **0.35 (used)** | **0** | **3 of 666** |
| 0.40 | 1 | 2 of 666 |
| 0.50 | 2 | 0 |

A first guess of 0.5 would have quarantined two real days. 0.35 gives no false alarms over two years of data and
catches 99.5% of the bugs. Similar measurements set the other checks: a sensor counts as frozen only after 20 hours
on one value, because some real days have a constant column over fewer hours.

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) running, with at least **6 GB of memory**
(Settings, Resources). The whole stack uses about 2 GB once it is up; the extra room is for building the images.

```bash
git clone https://github.com/arckived/mlops_lab6.git
cd mlops_lab6
docker compose up --build -d
```

The first build takes several minutes. Then open:

| Service | Address |
|---|---|
| Airflow | http://localhost:8080 |
| MLflow | http://localhost:5001 |
| Scoreboard | http://localhost:8501 |

### Replay a month with random faults

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id chaos_pipeline_defended --from-date 2011-03-01 --to-date 2011-03-31 --max-active-runs 1
```

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id chaos_pipeline_undefended --from-date 2011-03-01 --to-date 2011-03-31 --max-active-runs 1
```

Half of the days get a random fault (`chaos_rate` 0.5). The choice depends only on the date, so both pipelines get
the same faults on the same days.

### Break it on demand
In Airflow, open `chaos_pipeline_defended`, click **Trigger**, and choose a fault in the `fault` field. The run
replays the next unprocessed day with that fault. Watch the tasks in the Airflow graph, then the result on the
scoreboard.

### Stop

```bash
docker compose down
```

Add `-v` to also delete the data lake, the MLflow models and the Airflow history.

## Tests

The tests run outside Docker, in a virtual environment with Python 3.12 or 3.13:

```bash
pip install "apache-airflow==3.4.0" -r requirements-dev.txt
pytest -v
```

15 tests: every data fault is caught by its check on several real days; no false alarms on a sample of clean days
across both years; the 4 real data errors are flagged; outages, late and missing data behave as described; the
training bug makes a much worse model; the two DAGs have the expected tasks and settings; and full Airflow runs with
`dag.test()` quarantine a schema change, roll back a bad deployment, crash the undefended pipeline on an outage, and
show the undefended pipeline serving a bad deployment.

The fault matrix above comes from:

```bash
python scripts/fault_matrix.py
```

## Changes from the original lab

| Original Airflow lab | This project |
|---|---|
| One DAG that runs a fixed sequence of ML steps | Two DAGs built from the same code, with and without defences |
| Clean data, everything succeeds | 9 injected faults, chosen at random or on demand |
| Basic task dependencies | Sensors, branching, retries with backoff, `all_done` trigger rules, failure handling, backfill |
| Model saved to a file | MLflow Model Registry with `champion`, `challenger` and `last_good` aliases, gate and rollback |
| No measurement | A scoreboard of what was caught, how fast, and whether a bad model reached production |

## Project structure

```
mlops_lab6/
├── dags/
│   ├── chaos_pipeline.py      The two Airflow DAGs
│   └── chaosml/
│       ├── chaos.py           The faults and the simulated upstream source
│       ├── checks.py          Data validation (schema, values, frozen sensors, labels)
│       ├── pipeline.py        Each task's logic, as plain functions
│       ├── model.py           Model training and MLflow registry helpers
│       ├── scoreboard.py      The SQLite scoreboard
│       ├── data.py            The Bike Sharing data, one day at a time
│       └── config.py          Paths and thresholds
├── dashboard/app.py           Streamlit scoreboard
├── scripts/fault_matrix.py    Tests every fault in isolation against both pipelines
├── docker/                    Dockerfiles for Airflow, MLflow and the dashboard
├── docker-compose.yml
├── data/hour.csv              UCI Bike Sharing dataset
└── tests/
```

## Dataset credit

Fanaee-T, Hadi, and Gama, Joao. "Event labeling combining ensemble detectors and background knowledge."
Progress in Artificial Intelligence (2013): pp. 1-15. Data from Capital Bikeshare, via the
[UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/275/bike+sharing+dataset), licensed CC BY 4.0.
