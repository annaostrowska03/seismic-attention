# Test evidence

Logs and screenshots behind the "Actual result" column of the MS2 test documentation. Test types, test
IDs and how to run everything: [docs/testing.md](../testing.md).

| Path | Content |
|---|---|
| [pytest_all.txt](pytest_all.txt) | all 82 automated tests, run in the Spark container (Python 3.8), 2026-11-25 |
| [bluesky/](bluesky/README.md) | Bluesky source: smoke test, backfill, NiFi ingestion, Spark job, Hive checks, CI run, NiFi canvas |
| [bot_filter/](bot_filter/README.md) | Bluesky bot filter: tests of the rules, Spark job on all posts |
| [bluesky_features/](bluesky_features/README.md) | Bluesky features per earthquake: tests (also stream vs batch), Spark job, Hive table |
| [replay/](replay/README.md) | Replay of a simulated week (speed layer, batch layer, Airflow): tests, one simulated day, the demo week |
| [team/](team/README.md) | history (USGS, GDELT), coverage labels, streaming vs batch |
| [tests_service/](tests_service/README.md) | the test container as its own service: all tests, and tests next to a running replay DAG |

Each log starts with the test cases it covers, the command, the run time and the exit code.
