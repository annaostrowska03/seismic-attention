# Bot filter – test evidence

Outputs of the checks behind the "Actual result" column in [docs/bot_filter.md](../../bot_filter.md),
section 8. Each log starts with the test cases it covers, the command, the run time and the exit code.

| File | Test cases |
|---|---|
| `01_pytest_bot_filter.txt` | BOT-F-01 … BOT-F-07 (11 tests in the Spark container, Python 3.8) |
| `02_spark_bot_filter.txt` | BOT-I-01, BOT-Q-01 (Spark job on all posts in HDFS) |
| `03_eval_bot_filter.txt` | BOT-E-01 (the filter on the 400 posts labelled by hand by the team, 2026-12-12) |
