# Topic filter – test evidence

Checks of the threshold script for the topic filter ([docs/topic_filter.md](../../topic_filter.md),
section 2). The real result needs the labels; until then these logs show that the script works.
Each log starts with the test cases it covers, the command, the run time and the exit code.

| File | Test cases |
|---|---|
| `01_eval_topic_filter_dry_run.txt` | TOP-I-02: dry run on a made-up sample with made-up labels: refusals (no labels, half labelled, fewer than 40 "other"), the top-up, a planted threshold that the search finds |
| `02_pytest_topic_filter_eval.txt` | TOP-F-02: unit tests of the threshold search and the top-up draw, with the evaluation and score tests: 29 tests on the host (Python 3.12) and in the cluster container (Python 3.8), none skipped |

TOP-E-01 is the run on the real labels (`python scripts/eval_topic_filter.py`, docs/topic_filter.md section 3).
