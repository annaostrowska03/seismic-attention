# Topic filter – test evidence

Checks of the threshold script for the topic filter ([docs/topic_filter.md](../../topic_filter.md),
section 2), before the labels existed, and the run on the labels (TOP-E-01). Each log starts with the
test cases it covers, the command, the run time and the exit code.

| File | Test cases |
|---|---|
| `01_eval_topic_filter_dry_run.txt` | TOP-I-02: dry run on a made-up sample with made-up labels: refusals (no labels, half labelled, fewer than 40 "other"), the top-up, a planted threshold that the search finds |
| `02_pytest_topic_filter_eval.txt` | TOP-F-02: unit tests of the threshold search and the top-up draw, with the evaluation and score tests: 29 tests on the host (Python 3.12) and in the cluster container (Python 3.8), none skipped |
| `03_eval_topic_filter.txt` | TOP-E-01: the threshold on the 400 posts labelled by hand by the team (2026-12-12), chosen on one half and measured on the other, then chosen on both (`python scripts/eval_topic_filter.py`, docs/topic_filter.md section 3) |
