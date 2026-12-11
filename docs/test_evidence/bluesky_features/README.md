# Bluesky features per earthquake – test evidence

Outputs of the checks behind the "Actual result" column in
[docs/bluesky_features.md](../../bluesky_features.md), section 7. Each log starts with the test cases it
covers, the command, the run time and the exit code.

| File | Test cases |
|---|---|
| `01_pytest_bsky_features.txt` | BSF-F-01 … BSF-F-05, BSF-Q-02 (13 tests in the Spark container, Python 3.8; the topic filter test is skipped there because the container has no numpy, it runs in CI) |
| `02_spark_bsky_features.txt` | BSF-I-01, BSF-Q-01, BSF-Q-03 (Spark job on all data, check of the Hive table) |
