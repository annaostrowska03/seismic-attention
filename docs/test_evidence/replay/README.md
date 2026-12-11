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
