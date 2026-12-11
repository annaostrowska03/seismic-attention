# Test container as its own service – test evidence

`python scripts/run_spark_tests.py` runs the tests in a one-off container of the service `spark-tests`
(`docker-compose.yml`, profile `tests`, the Airflow image: Spark, Java, Python 3.8). Before, the container was
a copy of the `spark-master` service and also answered to the name `spark-master`, so a Spark job started at
the same time could connect to it and fail with "Failed to connect to spark-master". Each log starts with
the test cases it covers, the command, the run time and the exit code.

| ID | Objective | Steps | Expected result | Actual result |
|---|---|---|---|---|
| TST-I-01 | All tests run in the new service, with the same command as before | `python scripts/run_spark_tests.py -vv -rs` | exit 0; no test fails | passed: 152 passed, 1 skipped (`test_topic_filter.py`: no numpy in the image) |
| TST-I-02 | The tests can run next to a replay: `spark-master` stays the real master | trigger the DAG `seismic_replay_aomori_day`; meanwhile run the tests 3 times in a row and, every ~5 s, resolve `spark-master` in the Airflow container | the DAG succeeds; `spark-master` always resolves to the master container only; the test container has no `spark-master` alias | passed: DAG 7 of 7 tasks (5.5 min); `spark-master` → 172.18.0.8 (the master) in all checks; 3 test runs, each 152 passed |

| File | Test cases |
|---|---|
| `01_pytest_all_tests_service.txt` | TST-I-01 |
| `02_tests_during_replay_dag.txt` | TST-I-02: timeline (what `spark-master` resolves to, the DAG's running task, the test container and its aliases), the test runs, the Airflow task table |
