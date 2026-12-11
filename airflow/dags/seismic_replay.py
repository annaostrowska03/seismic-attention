"""Replay of simulated days through NiFi -> Kafka -> Spark, run day by day (docs/replay.md, section 6).

Two DAGs from one template, both started by hand (no schedule):
    seismic_replay_week        2025-12-05 .. 2025-12-12 (8 simulated days): the MS3 demo week
    seismic_replay_aomori_day  2025-12-08 only (the Aomori M7.6 earthquake): a short check

reset -> batch_init -> start_stream -> preload -> day_1 -> batch_day_2 -> day_2 -> ... -> finish -> compare

reset         stops a stream job of an earlier run, empties data/processed/replay, recreates the Kafka topic
              "replay" (1 partition), empties and starts the NiFi group "replay"
batch_init    batch layer before day 1: author tables until the start, batch model v1 (labels known 48 h
              after T0, so earthquakes up to 2 days before the start), online model v1 after test-then-train
              over the history, input files of the controller
start_stream  speed layer: Spark Structured Streaming on the topic, in the background
preload       the 26 hours before the start at once (the baselines of the first earthquakes)
day_N         one simulated day, 1 hour = 10 s (4 minutes)
batch_day_N   batch layer at the simulated midnight: author table until that day, new batch model version
finish        last line; waits until the stream job has handled everything
compare       stream vs batch features, delays, model scores -> data/processed/replay/out/compare.*
"""
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.bash import BashOperator

APP = "/opt/app"
CONTROLLER = f"python3 {APP}/scripts/replay_controller.py"
SUBMIT = "spark-submit --conf spark.executor.memory=1g --conf spark.driver.memory=1g"
STOP_FILE = Path(APP) / "data" / "processed" / "replay" / "out" / "stop"
SPEED = 360  # simulated seconds per real second: 1 hour = 10 s
STEP_MIN = 5  # simulated minutes per file of the controller


def stop_stream(context):
    """A failed task also stops the stream job (it would otherwise wait for the last line)."""
    STOP_FILE.parent.mkdir(parents=True, exist_ok=True)
    STOP_FILE.touch()


def replay_dag(dag_id: str, start: date, days: int, description: str) -> DAG:
    with DAG(dag_id=dag_id, description=description, doc_md=__doc__, start_date=datetime(2026, 12, 1),
             schedule=None, catchup=False, max_active_runs=1, tags=["replay", "ms3"],
             default_args={"retries": 0, "on_failure_callback": stop_stream}) as dag:
        tasks = [
            BashOperator(task_id="reset", bash_command=(
                f"{CONTROLLER} reset --start {start:%Y-%m-%d} --days {days} --speed {SPEED} --step-min {STEP_MIN}")),
            BashOperator(task_id="batch_init", bash_command=(
                f"{SUBMIT} --conf spark.cores.max=2 {APP}/scripts/spark_replay_batch.py init")),
            BashOperator(task_id="start_stream", bash_command=f"{CONTROLLER} start-stream"),
            BashOperator(task_id="preload", bash_command=f"{CONTROLLER} preload"),
        ]
        for n in range(1, days + 1):
            day = start + timedelta(days=n - 1)
            if n > 1:  # the stream holds one core of the worker, the batch layer gets the other
                tasks.append(BashOperator(task_id=f"batch_day_{n}", bash_command=(
                    f"{SUBMIT} --conf spark.cores.max=1 {APP}/scripts/spark_replay_batch.py day --day {day:%Y-%m-%d}")))
            tasks.append(BashOperator(task_id=f"day_{n}", doc_md=f"Simulated day {day:%Y-%m-%d}", bash_command=(
                f"{CONTROLLER} advance --until {day + timedelta(days=1):%Y-%m-%d}")))
        tasks.append(BashOperator(task_id="finish", bash_command=f"{CONTROLLER} finish"))
        tasks.append(BashOperator(task_id="compare", bash_command=(
            f"{SUBMIT} --conf spark.cores.max=2 {APP}/scripts/spark_replay_compare.py")))
        chain(*tasks)
    return dag


week = replay_dag("seismic_replay_week", date(2025, 12, 5), 8,
                  "MS3 demo week 2025-12-05..12, 1 simulated hour = 10 s")
aomori_day = replay_dag("seismic_replay_aomori_day", date(2025, 12, 8), 1,
                        "One simulated day (2025-12-08, Aomori M7.6): a short check")
