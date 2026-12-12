# Test evidence

Logs and screenshots behind the "Actual result" column of the MS2 and MS3 test documentation. Test
types, test IDs and how to run everything: [docs/testing.md](../testing.md).

| Path | Content |
|---|---|
| [pytest_all.txt](pytest_all.txt) | all 82 automated tests of MS2, run in the Spark container (Python 3.8), 2026-11-25 |
| [pytest_all_ms3.txt](pytest_all_ms3.txt) | all 199 automated tests of MS2 and MS3, in the service `spark-tests` (Python 3.8, the libraries of the cluster), 2026-12-11; none skipped |
| [pytest_all_ms3_209.txt](pytest_all_ms3_209.txt) | all 209 automated tests, in the service `spark-tests`, `main` at `ce56fd1` (after PR #26), 2026-12-12; none skipped |
| [ci_python38_steps_ms3.txt](ci_python38_steps_ms3.txt) | the steps of the CI job `pytest-python38` run locally in its image (`apache/spark:3.5.3-python3`), the code of all MS3 branches: 199 tests, none skipped, 2026-12-11 |
| [bluesky/](bluesky/README.md) | Bluesky source: smoke test, backfill, NiFi ingestion, Spark job, Hive checks, CI run, NiFi canvas |
| [bot_filter/](bot_filter/README.md) | Bluesky bot filter: tests of the rules, Spark job on all posts, evaluation on the labelled sample (BOT-E-01) |
| [bluesky_features/](bluesky_features/README.md) | Bluesky features per earthquake: tests (also stream vs batch), Spark job, Hive table |
| [topic_filter/](topic_filter/README.md) | Topic filter: dry run of the threshold script on made-up labels, tests of the threshold search and the top-up draw, the threshold on the labelled sample (TOP-E-01) |
| [replay/](replay/README.md) | Replay of a simulated week (speed layer, batch layer, Airflow): tests, one simulated day, the demo week |
| [models/](models/README.md) | Evaluation of the coverage models on 2024–2025: the model table from HDFS, the evaluation on the independent earthquakes and on all of them, its tables, tests |
| [team/](team/README.md) | history (USGS, GDELT), coverage labels, streaming vs batch |
| [tests_service/](tests_service/README.md) | the test container as its own service: all tests, and tests next to a running replay DAG |

Each log starts with the test cases it covers, the command, the run time and the exit code.
