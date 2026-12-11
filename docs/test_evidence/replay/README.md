# Replay of a simulated week – test evidence

Outputs of the checks behind the "Actual result" column in [docs/replay.md](../../replay.md), section 9.
Each log starts with the test cases it covers, the command, the run time and the exit code.

| File | Test cases |
|---|---|
| `01_pytest_replay_host.txt` | REP-F-01, REP-F-02 (12 tests on the host, Python 3.12) |
| `02_pytest_replay_spark.txt` | REP-F-01 … REP-F-03 (13 tests in the Spark container, Python 3.8; the topic filter test is skipped there because the container has no numpy, it runs in CI) |
| `03_replay_one_day.txt` | REP-I-01, REP-Q-01 … REP-Q-03: one simulated day (2025-12-08) by hand: batch layer before the day, controller and stream, stream-vs-batch check |
| `04_replay_week.txt` | REP-I-02, REP-Q-01 … REP-Q-03: the demo week (2025-12-05 .. 12) as the Airflow DAG `seismic_replay_week`: task states, batch layer reports, stream summary, stream-vs-batch check |
| `05_replay_one_day_dag.txt` | REP-I-01, REP-Q-01, REP-Q-02: the same day as the Airflow DAG `seismic_replay_aomori_day`, after the controller writes its files to `replay/tmp` first |
| `06_pytest_models_host.txt` | REP-F-02, REP-F-04 on the host (Python 3.12, no Java: the Spark part of the contract runs in 07 and 08) |
| `07_pytest_all_spark_tests_container.txt` | all tests, among them REP-F-01 … REP-F-04, in the `spark-tests` container: Python 3.8 and the pinned libraries of the cluster (river 0.19.0, lightgbm 4.6.0, numpy 1.24.4) |
| `08_ci_python38_steps.txt` | CI-02: the steps of the GitHub Actions job `pytest-python38`, run locally in the same image (`apache/spark:3.5.3-python3`): all tests on Python 3.8, none skipped |
| `09_replay_one_day_dag_models.txt` | REP-I-01, REP-I-03, REP-Q-01 … REP-Q-03: the DAG `seismic_replay_aomori_day` with the model files of `src/seismic_attention/model/` and the registry on HDFS: task states, batch layer report, the registry on HDFS (listing and records), stream summary, stream-vs-batch check, the 29 predictions with the batch version each used |
| `10_replay_one_day_dag_raw_posts.txt` | REP-I-01, REP-Q-01, REP-Q-02, REP-Q-04: the same day as the DAG, with the raw lines of `/raw/bsky` (copies included) as input and the deduplication of the stream: lines arrived, repeats, posts kept against the batch table |
| `11_replay_week_dag.txt` | REP-I-02, REP-I-03, REP-Q-01 … REP-Q-04: the demo week (2025-12-05 .. 12) as the DAG `seismic_replay_week` with the models, the registry on HDFS and the raw post lines: task states, batch layer reports, the registry on HDFS, stream summary, stream-vs-batch check |
| `12_pytest_replay_raw_posts_container.txt` | REP-F-01 … REP-F-04 with the code of the raw post lines (the deduplication test in `test_replay_speed.py`), in the `spark-tests` container |
