# Testing

How the data acquisition and pre-processing modules (MS2) and the analytical module (MS3) are tested, how
to run the tests, and the list of all test cases with their IDs. The same IDs are used in the MS2 and MS3
test documentation, in the module documents (MS2: [usgs.md](usgs.md), [gdelt.md](gdelt.md),
[bluesky.md](bluesky.md), [streaming.md](streaming.md); MS3: [bot_filter.md](bot_filter.md),
[bluesky_features.md](bluesky_features.md), [topic_filter.md](topic_filter.md), [replay.md](replay.md),
[model_evaluation.md](model_evaluation.md)) and in the logs in [test_evidence/](test_evidence/README.md).

## 1. Test types

| Type | Letter | What | How |
|---|---|---|---|
| Functional | F | single functions and modules: parsing, API client, backfill logic, Spark transformations, label rule, streaming deduplication; MS3: bot rules, features per earthquake, topic scores, replay controller and layers, model contract and registry, model evaluation | `pytest`, fake HTTP responses, small Spark data frames and made-up earthquakes; no network, no running stack |
| Integration | I | the pipeline on the Docker stack with real data: NiFi → Kafka/HDFS, Spark jobs, Hive tables; MS3: the replay DAGs in Airflow, the model handoff through HDFS | scripts in `scripts/` (commands below), Airflow |
| Quality | Q | the output of the transformations: duplicates, value ranges, completeness, counts equal to the input, stream equal to batch | `verify` scripts, Hive queries, control numbers of the Spark jobs, `spark_replay_compare.py` |
| Evaluation | E | MS3: how good a filter or a model is, against labels: a hand-labelled sample of posts (bot filter, topic filter), the media label of 2025 (models) | `scripts/eval_bot_filter.py`, `scripts/eval_topic_filter.py`, `scripts/run_model_eval.py`; the criteria are fixed before the run |

## 2. How to run

```bash
pytest                                   # host, Python 3.11+; Spark tests are skipped without Java
python scripts/run_spark_tests.py        # all tests in a one-off container (service spark-tests: Java, Python 3.8)
python scripts/run_spark_tests.py -k labels   # extra arguments go to pytest
python scripts/run_spark_tests.py -k contract # the contract of the coverage models (replay.md, section 4)
```

GitHub Actions (`.github/workflows/tests.yml`) runs all tests on every pull request and on every push to
`main`, with Java, so the Spark tests run too, in two jobs: `pytest` (Python 3.11, `requirements.txt`) and
`pytest-python38` (the Spark image, Python 3.8, the pinned libraries of the cluster from
`docker/airflow/requirements.txt`). Each job fails if any test is skipped.

Integration and quality checks need the stack (`docker compose up -d`, [SETUP.md](SETUP.md)) and the data;
they are run from the repository root:

```bash
python scripts/smoke_test.py                 # ENV-I-01
python scripts/verify_usgs_ingest.py         # USGS-I-01
python scripts/hive_usgs.py verify           # USGS-Q-01
python scripts/hive_gdelt.py verify          # GDELT-Q-01
python scripts/verify_bsky_ingest.py         # BSKY-I-01, BSKY-I-02
python scripts/hive_bsky.py verify           # BSKY-I-04, BSKY-Q-03, BSKY-Q-04
python scripts/bsky_backfill.py --dry-run    # BSKY-Q-02
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/load_history.py          # HIST-I-03
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/verify_history.py        # HIST-Q-01..04
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_coverage_labels.py # LAB-I-01
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bsky_preprocess.py # BSKY-I-03, BSKY-Q-01, BSKY-Q-05
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bsky_streaming.py  # STR-I-01 (options: streaming.md)
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/compare_stream_batch.py  # STR-Q-01
```

MS3 (details in the module documents):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bot_filter.py     # BOT-I-01, BOT-Q-01
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bsky_features.py  # BSF-I-01, BSF-Q-01, BSF-Q-03
python scripts/embed_posts.py                # TOP-I-01 (host, requirements-embeddings.txt; about 4 h on CPU)
python scripts/eval_bot_filter.py            # BOT-E-01, after the hand labelling
python scripts/eval_topic_filter.py          # TOP-E-01, after the hand labelling
docker compose --profile replay exec airflow airflow dags trigger seismic_replay_aomori_day   # REP-I-01, REP-I-03
docker compose --profile replay exec airflow airflow dags trigger seismic_replay_week         # REP-I-02, REP-Q-01 … REP-Q-04
python scripts/run_model_eval.py export      # MOD-I-01 (needs HDFS)
python scripts/run_model_eval.py             # MOD-I-02, MOD-E-01 … MOD-E-06, MOD-E-08
python scripts/run_model_eval.py --quakes all   # MOD-E-07
```

In Git Bash, prefix the `docker compose exec` commands with `MSYS_NO_PATHCONV=1`.

## 3. Test IDs

`<AREA>-<type>-<number>`, e.g. `BSKY-Q-02`.

| Area | Module | Owner |
|---|---|---|
| ENV, CI | Docker stack, full test suite, GitHub Actions | Gabriela (stack), Michał (CI) |
| USGS | live NiFi flow, Hive table `usgs_raw`, feature module | Anna, Gabriela (Hive) |
| HIST | history download (USGS, GDELT), loading to HDFS/Hive, checks of the history | Anna |
| GDELT | live NiFi flow, Hive tables `gdelt_raw`, `gdelt_files_raw` | Gabriela |
| LAB | coverage labels | Gabriela |
| BSKY | Bluesky backfill, NiFi ingestion, Spark pre-processing, Hive tables | Michał |
| STR | Spark Structured Streaming on the `bsky` topic | Norbert |
| BOT | Bluesky bot filter ([bot_filter.md](bot_filter.md), section 8) | Michał |
| BSF | Bluesky features per earthquake ([bluesky_features.md](bluesky_features.md), section 7) | Michał |
| TOP | topic filter: embeddings, scores, threshold ([topic_filter.md](topic_filter.md)) | Michał |
| REP | replay of a simulated week: controller, speed and batch layer, models, Airflow ([replay.md](replay.md), section 9) | Michał |
| MOD | evaluation of the coverage models on 2024–2025 ([model_evaluation.md](model_evaluation.md), [test_evidence/models/](test_evidence/models/README.md)) | Michał |
| TST | the test container as its own service ([test_evidence/tests_service/](test_evidence/tests_service/README.md)) | Michał |

## 4. Automated functional tests (209)

| Test file | Tests | IDs |
|---|---:|---|
| `tests/test_features.py` | 31 (`test_parse_place` has 11 cases, `test_parse_place_named_events` 17) | USGS-F-01 … USGS-F-03 |
| `tests/test_backfill.py` | 7 (`test_fetch_file_status` has 3 cases) | HIST-F-01 … HIST-F-04 |
| `tests/test_load_history.py` | 4 | HIST-F-05 … HIST-F-07 |
| `tests/test_nifi_gdelt_flow.py` | 6 | GDELT-F-01 … GDELT-F-03 |
| `tests/test_labels.py` | 17 | LAB-F-01 … LAB-F-07 |
| `tests/test_coverage_eda.py` | 5 | LAB-F-09, LAB-F-10 |
| `tests/test_bluesky_api.py` | 22 | BSKY-F-01 … BSKY-F-10, BSKY-F-15 |
| `tests/test_bluesky_preprocess.py` | 11 | BSKY-F-11 … BSKY-F-16 |
| `tests/test_bsky_streaming.py` | 1 | STR-F-01 |
| `tests/test_bot_filter.py` | 11 | BOT-F-01 … BOT-F-07 |
| `tests/test_evaluation.py` | 10 | BOT-F-08 |
| `tests/test_import_label_answers.py` | 10 | BOT-F-09 |
| `tests/test_bot_history.py` | 2 | BSF-F-01 |
| `tests/test_bsky_places.py` | 5 | BSF-F-02 |
| `tests/test_bsky_features.py` | 5 | BSF-F-03 … BSF-F-05 |
| `tests/test_bsky_features_stream.py` | 1 | BSF-Q-02 |
| `tests/test_topic_filter.py` | 4 | TOP-F-01 |
| `tests/test_eval_topic_filter.py`, `tests/test_label_sample.py` | 8 + 7 | TOP-F-02 |
| `tests/test_replay_controller.py` | 5 | REP-F-01 |
| `tests/test_replay_models.py` | 7 | REP-F-02 |
| `tests/test_replay_speed.py` | 2 | REP-F-03 |
| `tests/test_model_contract.py`, `tests/test_model_contract_spark.py` | 7 + 6 | REP-F-04 |
| `tests/test_model_evaluation.py`, `tests/test_model_evaluation_spark.py` | 19 + 1 | MOD-F-01 … MOD-F-05 |
| **Total** | **209** | last run: 209 passed, none skipped, in the service `spark-tests` (2026-12-12, `main` at `ce56fd1`, [test_evidence/pytest_all_ms3_209.txt](test_evidence/pytest_all_ms3_209.txt)) and in both jobs of GitHub Actions run #57; before it 199 passed, none skipped (2026-12-11, [test_evidence/pytest_all_ms3.txt](test_evidence/pytest_all_ms3.txt)); MS2: 82 ([pytest_all.txt](test_evidence/pytest_all.txt)) |

| ID | Objective | Tests |
|---|---|---|
| USGS-F-01 | Parse the USGS `place` text | `test_parse_place`, `test_parse_place_named_events` |
| USGS-F-02 | Local solar hour | `test_local_hour` |
| USGS-F-03 | Feature record and Spark schema | `test_usgs_features`, `test_spark_schema_matches_feature_names` |
| HIST-F-01 | Split the period into monthly USGS queries | `test_month_ranges_across_new_year`, `test_month_ranges_part_of_month` |
| HIST-F-02 | GDELT file names of a day | `test_day_stamps` |
| HIST-F-03 | Keep only earthquake articles | `test_parse_gkg_keeps_only_earthquake_articles` |
| HIST-F-04 | Status of a GDELT file | `test_fetch_file_status` (ok / missing / broken) |
| HIST-F-05 | USGS record to table row | `test_usgs_coordinates_time_and_types` |
| HIST-F-06 | GDELT article to table row | `test_gdelt_locations_and_time`, `test_gdelt_without_locations` |
| HIST-F-07 | GDELT file log types | `test_file_log_types` |
| GDELT-F-01 | Only the GKG line of `lastupdate.txt` | `test_gkg_url_is_the_gkg_line_only`, `test_https_url_is_accepted`, `test_no_gkg_line_gives_no_match` |
| GDELT-F-02 | File time read from the URL | `test_gdelt_stamp_is_the_time_of_the_gkg_file`, `test_translated_file_has_no_stamp` |
| GDELT-F-03 | HDFS folders follow the team convention | `test_hdfs_directories_follow_the_team_convention` |
| LAB-F-01 … LAB-F-07 | coverage label rule | see [gdelt.md](gdelt.md), section 11 |
| LAB-F-09, LAB-F-10 | coverage tables of the exploratory analysis (MS3) | see [gdelt.md](gdelt.md), section 11 |
| BSKY-F-01 … BSKY-F-16 | Bluesky client, backfill and pre-processing | see [bluesky.md](bluesky.md), section 11 |
| STR-F-01 | Deduplication survives a restart of the streaming query | `test_dedup_survives_restart` |
| BOT-F-01 … BOT-F-09 | bot rules, author table, evaluation code, import of labels typed in a text file | see [bot_filter.md](bot_filter.md), section 8 |
| BSF-F-01 … BSF-F-05, BSF-Q-02 | features per earthquake, place names, stream equal to batch | see [bluesky_features.md](bluesky_features.md), section 7 |
| TOP-F-01, TOP-F-02 | topic scores, threshold search, top-up draw of the labelling sample | see [test_evidence/topic_filter/](test_evidence/topic_filter/README.md) |
| REP-F-01 … REP-F-04 | replay controller, models in the replay, speed layer, model contract | see [replay.md](replay.md), section 9 |
| MOD-F-01 … MOD-F-05 | metrics, no leakage, references, bootstrap of days, independent earthquakes | see [test_evidence/models/](test_evidence/models/README.md) |

`LAB-F-08` is a manual check of the label tests themselves (6 deliberate errors in `labels.py`, each
caught by a test).

## 5. Integration and quality checks

| ID | Objective | Result | Evidence |
|---|---|---|---|
| ENV-I-01 | Docker stack healthy | 6/6 services OK | `bluesky/01_smoke_test.txt` |
| CI-01 | All automated tests pass in the Spark container | 82 passed (25.11, MS2); 169 passed, none skipped, in the service `spark-tests` (11.12, after PR #17); 199 passed, none skipped (11.12, the code of all MS3 branches); 209 passed, none skipped (12.12, `main` at `ce56fd1`, after PR #26) | `pytest_all.txt`, `replay/07_pytest_all_spark_tests_container.txt`, `pytest_all_ms3.txt`, `pytest_all_ms3_209.txt` |
| CI-02 | All tests pass in GitHub Actions on Python 3.11 and 3.8, none skipped | passed: all 57 runs up to the merge of PR #26 green (every pull request and every push to `main`); MS2: run #28 on `main` (merge of PR #11); MS3: run #40 on `main` (merge of PR #17); latest: run #57 on `main` (merge of PR #26, `ce56fd1`), both jobs `pytest` and `pytest-python38` green with the 209 tests (a skipped test fails the job); run #54 (merge of PR #24): 199 passed in both jobs (junit reports); the steps of the job `pytest-python38` run locally in its image: 169 passed, none skipped (11.12, after PR #17); 199 passed, none skipped (11.12, the code of all MS3 branches) | `bluesky/ci_run.png`, `replay/08_ci_python38_steps.txt`, `ci_python38_steps_ms3.txt` |
| USGS-I-01 … USGS-I-04 | live flow: HDFS vs Kafka, new event, restart, import | passed (16.–22.11) | [usgs.md](usgs.md), section 11 |
| USGS-Q-01, USGS-Q-02 | `usgs_raw` valid; `verify` detects an error | passed (21.11) | [usgs.md](usgs.md), section 11 |
| HIST-I-01 | USGS history download | 35 monthly files | – |
| HIST-I-02 | GDELT download can be resumed | finished days skipped | – |
| HIST-I-03 | Load the history to HDFS and Hive | 22 033 / 465 320 / 101 280 rows | `team/01_load_history.txt` |
| HIST-I-04 | Exploratory analysis on the full history | `report.md`, 15 CSV tables and `quake_coverage` written (22.11) | `data/processed/eda_history/` (not in Git) |
| HIST-Q-01 | Hive has every downloaded record | 3/3 OK | `team/06_verify_history.txt` |
| HIST-Q-02 | USGS values valid | 6/6 OK | `team/06_verify_history.txt` |
| HIST-Q-03 | GDELT articles valid | 3/4 OK; 5 duplicate ids, an error of the source | `team/06_verify_history.txt` |
| HIST-Q-04 | GDELT file log complete | 3/3 OK | `team/06_verify_history.txt` |
| HIST-Q-05 | Statistics of the study period | USGS ids unique; 70 176 GDELT files = expected | `team/04_usgs_gdelt_period_stats.txt` |
| GDELT-I-01 … GDELT-I-03, GDELT-Q-01 | live GDELT flow and Hive tables | passed (21.11) | [gdelt.md](gdelt.md), section 11 |
| LAB-I-01, LAB-Q-01, LAB-Q-02 | label table and its checks | passed (22.11) | `team/02_coverage_labels.txt`, `team/03_hive_label_checks.txt` |
| LAB-I-02, LAB-Q-03 | coverage tables of the exploratory analysis; totals agree with the label table and the model evaluation | passed (20.12) | `team/07_coverage_eda.txt` |
| BSKY-I-01 … BSKY-I-04, BSKY-Q-01 … BSKY-Q-05 | Bluesky ingestion, Spark job, Hive tables | passed (21.–22.11) | `bluesky/` |
| STR-I-01 | Streaming job reads topic `bsky` | 99 micro-batches, 1 973 106 messages | `team/05_stream_vs_batch.txt` |
| STR-Q-01 | Stream counts equal batch counts | 0 of 539 714 minutes differ | `team/05_stream_vs_batch.txt` |
| TST-I-01, TST-I-02 | Tests in their own service; tests next to a running replay | passed (11.12): 152 passed, 1 skipped (numpy not yet in the image); DAG 7 of 7 tasks next to 3 test runs | `tests_service/` |
| BOT-I-01, BOT-Q-01 | Author table from all posts in HDFS; every post of the period once | passed (10.12): 223,461 authors in 76 s; 1,370,530 = 1,370,530 posts | `bot_filter/` |
| BOT-E-01 | Bot filter on the sample labelled by hand by the team | passed (12.12): weighted precision 0.973 [0.938, 0.997] (expected ≥ 0.90), recall 0.821 [0.769, 0.871] (expected ≥ 0.80), F1 0.891 | `bot_filter/03_eval_bot_filter.txt`; [bot_filter.md](bot_filter.md), section 4 |
| BSF-I-01, BSF-Q-01, BSF-Q-03 | Feature table from all data; one row per earthquake; plausible values | passed (11.12): 14,956 rows in 125 s, 0 / 0 missing; the M7.6 Aomori earthquake first | `bluesky_features/` |
| TOP-I-01, TOP-I-02 | Topic scores for all posts; the threshold script on made-up labels | passed: 1,370,530 score rows; the dry run refuses incomplete labels and finds a planted threshold | `topic_filter/` |
| TOP-E-01 | Topic threshold chosen on one half of the sample, checked on the other | passed (12.12, reported; no minimum fixed): chosen on A, measured on B: F1 0.669 [0.492, 0.812]; the other way round: 0.743 [0.593, 0.865]; threshold to use `score_mean` < 0.00545 (expected F1 0.706) | `topic_filter/03_eval_topic_filter.txt`; [topic_filter.md](topic_filter.md), section 4 |
| REP-I-01 … REP-I-03 | One day and the week in Airflow; the model handoff through HDFS | passed (11.12): day 7 of 7 tasks, 6.0 min; week 21 of 21 tasks, 37 min (both models learning only from independent earthquakes); 8 batch and 9 online versions, every prediction with the batch version valid at its T0 + 15 | `replay/` (latest: `13_replay_week_dag_aftershocks.txt`) |
| REP-Q-01 … REP-Q-04 | Stream = batch; event and emission time; no label before it is known; one copy of every post | passed (11.12, week): 177 of 177 equal; delay 7.5 s median; v1 from 8,783 labels known at the start; 68,026 lines → 48,248 posts = the batch table | `replay/13_replay_week_dag_aftershocks.txt` |
| MOD-I-01, MOD-I-02 | The model table equals the replay's training data; the whole evaluation in one command | passed (11.12): 14,956 rows, 0 differences (25 columns with the aftershock flag); 22 series on the 4,504 independent earthquakes of 2025, 137 s | `models/`, `replay/15_model_table_export_after_aftershocks.txt` |
| MOD-E-01 … MOD-E-08 | What the Bluesky columns add, the bot filter, references, drift, magnitude, training time, aftershocks, where Bluesky helps | MOD-E-01, MOD-E-03 (batch), MOD-E-06 met; MOD-E-05, MOD-E-07, MOD-E-08 reported; MOD-E-02 (the bot filter costs 0.006 ROC AUC for a model that knows the location) and MOD-E-04 (monthly retraining 0.008 ROC AUC below the frozen model) not met | `models/`, [model_evaluation.md](model_evaluation.md), section 3 |

Paths in the last column are relative to [test_evidence/](test_evidence/README.md).

## 6. Not covered yet

- The `broken` status of the live GDELT flow (hard to produce on purpose).
- The live USGS and GDELT flows are checked on the days they ran (from 16.11.2026), not on the whole period.
- The models are placeholders. The real batch model (Anna) and the online model with burst
  detection (Norbert) replace their bodies; the contract tests (REP-F-04), the replay and the
  evaluation (MOD-*) then run on them unchanged.
- Not measured: the highest post rate the stream keeps up with (one Kafka partition), and the replay of
  the whole period (about 57 hours, estimated from the week).
- The serving layer in Cassandra and the second prediction at T0: no tests yet (MS4).
