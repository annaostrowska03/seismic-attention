# Replay of a simulated week (speed layer, batch layer, Airflow)

The replay runs a stretch of the study period again, as if it were live, through the real ingestion path:
files → NiFi → Kafka → Spark Structured Streaming. A simulated clock releases every post, earthquake and
media label at the moment a live system would have received it. The speed layer predicts, for every
earthquake, at T0 + 15 minutes, whether the media will cover it. The batch layer updates the bot verdicts
and the batch model at every simulated midnight. Airflow runs it all day by day.

The demo week is 2025-12-05 .. 2025-12-12 (8 simulated days, with the M7.6 Aomori earthquake on 8 December),
at 1 simulated hour = 10 real seconds.

| Lambda part | In the replay | Code |
|---|---|---|
| Ingestion | the controller writes one file per 5 simulated minutes; NiFi group `replay` publishes each line to the Kafka topic `replay` | [controller.py](../src/seismic_attention/replay/controller.py), [replay_controller.py](../scripts/replay_controller.py), [nifi_replay_flow.py](../scripts/nifi_replay_flow.py) |
| Speed layer | Structured Streaming on the topic: features at T0 + 15 → predictions; online model learns from the labels | [speed.py](../src/seismic_attention/replay/speed.py), [spark_replay_stream.py](../scripts/spark_replay_stream.py) |
| Batch layer | author tables `until=<day>`, a batch model version per day, the online model's warm start; models saved to HDFS (`/models/coverage`) | [spark_replay_batch.py](../scripts/spark_replay_batch.py), [model/](../src/seismic_attention/model/), [models.py](../src/seismic_attention/replay/models.py), [registry.py](../src/seismic_attention/replay/registry.py) |
| Serving layer | predictions on HDFS + Hive table `seismic.replay_predictions` (Cassandra later) | [serving.py](../src/seismic_attention/replay/serving.py) |
| Orchestration | Airflow DAG: init → stream → one task per simulated day → checks | [seismic_replay.py](../airflow/dags/seismic_replay.py) |
| Checks | stream vs batch features, delays, model scores | [spark_replay_compare.py](../scripts/spark_replay_compare.py) |

The two models are **placeholders** in the files where the real models go (`src/seismic_attention/model/`,
section 4). They show that the pipeline works; Anna's batch model and Norbert's River model replace their
bodies, and the batch layer hands each new model to the stream through the registry on HDFS.

## 1. Data flow

```
Airflow task day_N                 NiFi group "replay"                Kafka              Airflow container (driver)
replay_controller.py advance  -->  ListFile (every 1 s)          -->  topic "replay"  -->  spark_replay_stream.py
data/processed/replay/inbox/       -> FetchFile                       1 partition,        foreachBatch -> SpeedLayer
  000001.jsonl, 000002.jsonl ...   -> PublishKafka_2_6                transactions         |
  (one file = 5 simulated min)        (1 line = 1 message)                                 v
                                                                    HDFS /serving/replay/predictions
Airflow tasks batch_init, batch_day_N: spark_replay_batch.py        Hive seismic.replay_predictions
  -> HDFS /curated/bsky/authors_until/until=<day> (bot verdicts)   data/processed/replay/out/predictions.jsonl
  -> HDFS /models/coverage/batch/v000N (batch model of the day) --> read by the stream (valid_from)
     HDFS /models/coverage/online/v000N (River; v1 from batch_init, then from the stream once a day)
```

Everything runs in the Docker stack. The Spark driver of the stream runs in the `airflow` container
(the executors on the Spark worker). Local files are in `data/processed/replay/`, which is not in Git:
`input/` (from the batch layer), `inbox/` (for NiFi), `tmp/` (files being written), `out/` (logs,
status, results) and `state.json` (the clock). The models are on HDFS (section 4).

## 2. Controller: the simulated clock

What is released, and when:

| Line | Released at | Why |
|---|---|---|
| a post (a line of the raw Bluesky daily files, unchanged; copies too) | its `indexedAt` | the post becomes visible when Bluesky indexes it; the feature table counts posts the same way |
| `{"quake": {...}}` (id, T0, magnitude, place, coordinates) | T0 | see limitation 1 in section 8 |
| `{"label": {...}}` (id, `covered`, `aftershock`) | T0 + 48 h | the media label needs 48 hours of GDELT articles; the aftershock flag depends only on earlier earthquakes, so it can come with the label |
| `{"replay": {"seq", "clock", "wall", "end", ...}}` | last line of every file | "everything up to `clock` is here" |

- **Input** (`spark_replay_batch.py init`, section 4):
  - `input/posts.tsv`: the lines of the raw daily files (`/raw/bsky`, as NiFi stored them, copies
    included) of the posts indexed from 26 h before the start to the end.
  - `input/quakes.jsonl`: the earthquakes of the feature table.
  - `input/labels.jsonl`: labels that become known during the replay, also of aftershocks, with the flag
    `aftershock` of `coverage_labels` (a stronger or equal earthquake within 250 km in the 48 h before).
- **One file per step.** One step is 5 simulated minutes, so at 1 h = 10 s a file comes every 0.83 s.
  A file is first written to `tmp/` and then moved into `inbox/` in one step (the same disk), so NiFi
  never reads half a file.
- **Preload.** It releases the 26 hours before the start in one file:
  - the stream needs the 24 hours before an earthquake for its baseline;
  - earthquakes of the last 60 minutes before the start are included;
  - labels are not, because the labels known before the start are already in the models.
- **Pace.** `advance --until <time>` writes each file when its simulated time has passed at the chosen
  speed. The pace counts from the start of each call, so the pause of a batch task between two days
  does not cause a burst of files.
- **State.** The clock and the counts are kept in `state.json`, so every simulated day is its own
  Airflow task.

Commands (inside the `airflow` container, `python3 /opt/app/scripts/replay_controller.py ...`):

| Command | What it does |
|---|---|
| `reset --start 2025-12-05 --days 8` | stops a stream job of an earlier run, empties `data/processed/replay`, recreates the Kafka topic `replay` (1 partition), empties and starts the NiFi group `replay` (created if missing) |
| `start-stream` | starts the stream job in the background, waits until it runs |
| `preload` | the 26 hours before the start, at once |
| `advance --until 2025-12-06` | moves the clock to the given time |
| `finish` | writes the last line (`"end": true`), waits until the stream job has handled everything |
| `status` | the clock, the counts and the stream's last status |

**NiFi group `replay`** ([nifi/flows/replay.json](../nifi/flows/replay.json), built by
`scripts/nifi_replay_flow.py`):
- ListFile: every 1 s, only `\d{6}\.jsonl`, timestamps with millisecond precision.
- FetchFile.
- PublishKafka_2_6: one message per line, `acks=all`, one transaction per file.
- All connections are FIFO.

The order of the lines is kept by the single partition. The stream also checks the order itself
(section 3).

## 3. Speed layer

`spark_replay_stream.py` reads the topic with Structured Streaming:
- `startingOffsets=earliest`;
- `read_committed`, so it never sees half a file;
- at most 20,000 lines per micro-batch;
- a trigger every second;
- a checkpoint in `hdfs:///checkpoints/replay_stream`.

Each micro-batch goes to `SpeedLayer.process` (`foreachBatch`):

1. **Parse.** Lines are parsed with the raw post schema plus the `quake`, `label` and `replay` structs.
   Posts get the same flags as in the batch job (`add_flags`: in the period, unrelated posts with the
   same excluded words). **Copies:** the first line of a `uri` is kept; a later one is a repeat, counted
   and dropped, also after the post has left memory (arrived = repeats + kept, in `stream_summary.json`
   as `post_lines`). The driver keeps the posts of the last 25 hours (24 h baseline + 15 minutes +
   margin).
2. **Clock.** The stream's clock is the newest heartbeat whose predecessors (`seq`) have all arrived.
   If a file is late or lost, the clock waits instead of moving past missing data. A lost file is
   therefore visible (the run does not finish), never silent. A repeated file changes nothing (NiFi
   delivers at least once): posts are kept by `uri`, earthquakes by `id` and clock lines by `seq`, and a
   repeated label finds no input left to learn from.
3. **Features.** When the clock passes T0 + 15 of an earthquake, its features are computed with
   `features_at`, the same Spark function that builds the batch table
   ([bluesky_features.md](bluesky_features.md), section 4). The bot verdicts are those of the post's day,
   from the batch layer's author tables `until=<day>`: every day from the start of the earliest 24-hour
   baseline to the clock's day, also when the stream runs late (`verdict_days`). Earthquakes due in the
   same micro-batch are computed together.
4. **Predictions.**
   - Batch model: the version valid at T0 + 15 (the newest with `valid_from` ≤ T0 + 15). A new version
     is loaded from HDFS and tried once on a made-up earthquake as soon as the batch layer registers it,
     so no real prediction waits for the loading.
   - Online model: its current state.
5. **Labels.** A label arriving at T0 + 48 h teaches the online model (test-then-train: every earthquake
   is predicted before its label is known). At equal times the label comes first, because it is known at
   that moment. Inputs of earthquakes predicted before the start come from `input/pending.json`. The
   label of an aftershock is not learnt (counted as `labels_of_aftershocks_not_learnt`): it looks covered
   because the articles about the main shock name the same place. Both models learn only from
   independent earthquakes, as the training data of MS2 and the evaluation
   ([model_evaluation.md](model_evaluation.md)); aftershocks are still predicted.
6. **Snapshot.** Once per simulated day the online model is saved to the registry on HDFS
   (`/models/coverage/online`, pickle).

The stream ends after the controller's last line, or when `out/stop` exists (a failed Airflow task
creates it). It writes `out/stream_status.json` after every micro-batch and `out/stream_summary.json` at
the end. It uses one core (`spark.cores.max=1`); the Spark worker has 2, and the batch layer gets the
other.

## 4. Batch layer and models

`spark_replay_batch.py init`, before day 1:
- empties the HDFS outputs of an earlier run (predictions, stream features, checkpoint, model registry);
- writes the controller's input (section 2);
- writes the author tables `until=` the start day and the 2 days before. The posts in memory at the
  first earthquakes reach back 25 hours. Existing tables are kept: they depend only on the date;
- trains **batch model v1** (`batch_model.py`) on the labels of the independent earthquakes known at the
  start (T0 + 48 h ≤ start; for the week: earthquakes with T0 before 3 December 00:00; aftershocks left
  out, `aftershocks_left_out` in the summary) and saves it to `hdfs:///models/coverage/batch`;
- builds **online model v1** (`online_model.py`) with a warm start: test-then-train over 2024-01-01 .. start,
  every label arriving 48 h after T0, and saves it to `hdfs:///models/coverage/online`. So on day 1 the
  online model has already learned about 9,000 labels of independent earthquakes and does not guess; it
  predicts the aftershocks too but does not learn their labels (`aftershocks_not_learnt`);
- saves the inputs of the earthquakes whose labels arrive only during the replay (`pending.json`; not
  for aftershocks).

`spark_replay_batch.py day --day D` runs at every simulated midnight, between day N−1 and day N. It writes
the author table `until=D` and batch model version N to the registry, valid from D 00:00, trained on the
labels of the independent earthquakes known then. The simulated clock stands still while it runs.

**Models.** The replay runs the two files of [src/seismic_attention/model/](../src/seismic_attention/model/).
Now they hold placeholders; the real models replace their bodies and the replay picks them up without other
changes. What both get and return is fixed in [contract.py](../src/seismic_attention/model/contract.py):

- **Input:** one row per earthquake with the columns `contract.INPUT_COLUMNS`: the USGS features of
  [features.py](../src/seismic_attention/features.py) (`mag`, `depth_km`, `latitude`, `longitude`,
  `hour_utc`, `hour_local`, `weekday`, `place_distance_km`, `place_name`, `place_region`) and the Bluesky
  features known at T0 + 15 ([bluesky_features.md](bluesky_features.md), section 2: `window_complete`,
  `t0_*`, `t15_*`). Any value may be NULL. Never `eda_t60_*` (known only at T0 + 60) and never the label.
- **Output:** P(covered) = the probability of a GDELT article within 48 h (`labels.py`).
- **Environment:** Python 3.8 with the versions of [docker/airflow/requirements.txt](../docker/airflow/requirements.txt)
  (river 0.19.0, lightgbm 4.6.0, scikit-learn 1.3.2, numpy 1.24.4, pandas 2.0.3). Python model code runs
  only on the driver (the Airflow container): the Spark workers have no numpy, so no Python UDFs.
  The host's `requirements.txt` installs newer versions; check what you use with the test below.
- **Check:** `python scripts/run_spark_tests.py -k contract`; CI runs the same tests on every pull request,
  on Python 3.11 and on Python 3.8 with the versions above. They fail on a wrong output format, an
  `eda_t60_*` input, a training over the time limit and code that needs Python 3.9+.

| | Batch model (Anna) | Online model (Norbert) |
|---|---|---|
| File | [model/batch_model.py](../src/seismic_attention/model/batch_model.py) | [model/online_model.py](../src/seismic_attention/model/online_model.py) |
| To write | `INPUT_COLUMNS` (a subset of the contract) and `train(train_df)` | `features(row)` and `create_model()` |
| Format | Spark ML `PipelineModel` whose `transform()` adds `probability` (recommended, e.g. `GBTClassifier`); or LightGBM: `FORMAT = "lightgbm"` and `train_lightgbm(features, covered)` returning a `lightgbm.Booster` | a River classifier or pipeline (`predict_proba_one`, `learn_one`), picklable |
| Trained | by the batch layer at every simulated midnight, from scratch, on the labels of independent earthquakes known then (8,783 to 8,870 in the demo week; aftershocks are left out) | one label at a time, when it arrives (48 h after T0), aftershocks skipped; before the replay: test-then-train over the history |
| Runs on | Spark ML: in the JVM of the executors (training and prediction); LightGBM: on the driver | the driver (speed layer) |
| Time limit (`contract.py`) | training on 15,000 earthquakes ≤ 180 s | 15,000 predictions and updates ≤ 60 s; one prediction ≤ 20 ms |
| Saved as | `hdfs:///models/coverage/batch/v000N/` (Spark ML) or `v000N.txt` (LightGBM) | `hdfs:///models/coverage/online/v000N.pkl` |
| Placeholder now | logistic regression (Spark ML) on the magnitude and 5 log-scaled Bluesky counts | River `StandardScaler` → `LogisticRegression` on the same 6 inputs |

**Model registry on HDFS** (`hdfs:///models/coverage`, [registry.py](../src/seismic_attention/replay/registry.py)):
the arrow from the batch layer to the speed layer.

```
batch layer (Airflow tasks batch_init, batch_day_N)        speed layer (stream job, driver in the airflow container)
  trains batch_model.py on the labels known at midnight      for the earthquakes due at T0 + 15:
  -> /models/coverage/batch/v000N/       the model             newest batch record with valid_from <= T0 + 15
  -> /models/coverage/batch/v000N.json   its record  ------->  load the model once, predict (Spark ML: JVM)
  warm start of online_model.py
  -> /models/coverage/online/v0001.pkl + .json  ------------>  start of the online model
                                                               once a simulated day:
                                                     <-------  /models/coverage/online/v000N.pkl + .json
```

A record holds `version`, `valid_from` (the midnight whose labels the model was trained on), `format`, `path`
and the training numbers (`n_train`, `fit_seconds`, `train_scores`). It is written after the model, under a
temporary name and then renamed, so the stream never sees half a model. `batch_init` empties the registry
before a replay.

## 5. Serving layer: predictions

One row per earthquake, written when its features are known:

| Column | Meaning |
|---|---|
| `id`, `mag` | USGS event id, magnitude |
| `t0`, `t_features` | event time T0 and T0 + 15 min (when the features are complete) |
| `emitted_sim`, `emitted_wall` | when the prediction came out: on the simulated clock and in real time (UTC) |
| `latency_sim_min` | `emitted_sim` − `t_features`, in simulated minutes |
| `latency_real_s` | `emitted_wall` − the real time at which the controller released the clock line that made the earthquake due, in seconds |
| `t15_posts`, `t15_lift`, `t15_posts_place`, `t0_posts_60m`, `t15_concurrent_quakes` | the model's Bluesky inputs |
| `p_batch`, `batch_version` | probability of media coverage from the batch model, and its version |
| `p_online`, `online_learned` | the same from the online model, and how many labels it had learned |

**How to read the delay.** At 1 h = 10 s, one real second is 6 simulated minutes. A processing time of
a few seconds therefore looks like half an hour on the simulated clock. `latency_real_s` is the delay a
live system would add after T0 + 15; `latency_sim_min` depends on the replay speed.

Where the rows go:
- now: Parquet `hdfs:///serving/replay/predictions` (Hive external table `seismic.replay_predictions`,
  created by the checks), and `data/processed/replay/out/predictions.jsonl`;
- later: Cassandra (Norbert). `serving.CassandraSink` has the same `write(rows)`. A suggested table:
  partition key = simulated day, clustering by `t_features` (newest first) and `id`, so a dashboard
  reads the latest predictions of a day from one partition.

## 6. Airflow

The `airflow` service in `docker-compose.yml` has the profile `replay`, so it starts only on request:
- Airflow 2.10.5 `standalone` (SQLite, SequentialExecutor), built on the Spark 3.5.3 image
  (`docker/airflow/Dockerfile`). So `spark-submit` and the Python 3.8 of the cluster are there, and the
  stream's driver runs in this container.
- UI: **http://localhost:8085**, user `admin`, password `seismic` (variable `AIRFLOW_ADMIN_PASSWORD`).
- Port and password can be changed in `.env` (`AIRFLOW_PORT`, `AIRFLOW_ADMIN_PASSWORD`).

```bash
docker compose --profile replay up -d airflow      # the first time it builds the image (a few minutes)
# UI -> DAG seismic_replay_week -> Trigger (no schedule), or:
docker compose --profile replay exec airflow airflow dags unpause seismic_replay_week
docker compose --profile replay exec airflow airflow dags trigger seismic_replay_week
```

| DAG | Simulated days | Real time |
|---|---|---|
| `seismic_replay_week` | 2025-12-05 .. 12 (8 days) | 37–38 min (section 7; 44 min in the first night run) |
| `seismic_replay_aomori_day` | 2025-12-08 (1 day): a short check | 5 min (author tables of these days already on HDFS; otherwise about 8 min) |

Tasks:

```
reset -> batch_init -> start_stream -> preload -> day_1 -> batch_day_2 -> day_2 -> ... -> day_8 -> finish -> compare
```

- `day_N` = one simulated day (4 real minutes).
- `batch_day_N` = the batch layer at the simulated midnight before day N.
- A failed task creates `out/stop`, so the stream job ends too.
- Logs of every task are in the UI; the stream job's log is `data/processed/replay/out/stream.log`.

Without Airflow, the same steps by hand, from the repository root:

```bash
A="docker compose --profile replay exec -T airflow"
$A python3 /opt/app/scripts/replay_controller.py reset --start 2025-12-08 --days 1
$A spark-submit --conf spark.cores.max=2 /opt/app/scripts/spark_replay_batch.py init
$A python3 /opt/app/scripts/replay_controller.py start-stream
$A python3 /opt/app/scripts/replay_controller.py preload
$A python3 /opt/app/scripts/replay_controller.py advance --until 2025-12-09
$A python3 /opt/app/scripts/replay_controller.py finish
$A spark-submit --conf spark.cores.max=2 /opt/app/scripts/spark_replay_compare.py
```

The tests (`python scripts/run_spark_tests.py`) can run during a replay: they run in the service
`spark-tests`, which does not answer to the name `spark-master`
([test evidence](test_evidence/tests_service/README.md)). After a change in `docker/airflow/` (e.g. a new
library for a model) rebuild the image: `docker compose --profile replay up -d --build airflow`.

## 7. Checks and results

`spark_replay_compare.py` (the last task) writes `out/compare.txt` and `out/compare.json`. It checks:
1. **Stream vs batch.** The features the stream computed (`hdfs:///replay/stream_features`) against the
   batch table, column by column. NULLs must match; place names are compared as sets.
2. **Completeness.** Every earthquake with T0 + 15 inside the replay is predicted, exactly once.
3. **Delays.** `latency_sim_min` and `latency_real_s`: median, 90th percentile, maximum.
4. **Model scores.** Both models, on the replay's independent earthquakes whose label is known (the
   models learn only from those) and, next to it, on all labelled earthquakes (aftershocks too). Every
   earthquake was predicted at T0 + 15, long before its label.
5. **Hive.** It creates `seismic.replay_predictions` and counts its rows.
6. **Posts.** The raw lines that arrived in the stream, the repeats it dropped and the posts it kept,
   against the posts of the batch table indexed in the same hours: the stream must keep exactly as many.

| | One day (2025-12-08) | Demo week (2025-12-05 .. 12) |
|---|---|---|
| Released: post lines (posts) / earthquakes / labels | 30,337 (22,039) / 31 / 22 | 68,026 (48,248) / 177 / 167 (70 of aftershocks) |
| Posts in the stream: arrived / repeats / kept (batch table) | 30,337 / 8,298 / 22,039 (22,039) | 68,026 / 19,778 / 48,248 (48,248) |
| Earthquakes predicted / expected | 29 / 29 | 177 / 177 |
| Stream = batch (all model columns) | 29 of 29 | 177 of 177 |
| Delay, real seconds: median / p90 / max | 8.9 / 13.9 / 16.1 | 7.5 / 10.0 / 14.4 |
| Delay, simulated minutes: median / p90 | 51.6 / 82.6 | 42.2 / 58.3 |
| Batch model (Spark ML): AUC / log loss, independent earthquakes | – | 0.50 / 0.67 (n = 102) |
| … all labelled earthquakes | 0.70 / 0.41 (n = 29) | 0.64 / 0.57 (n = 177) |
| Online model (River): AUC / log loss, independent earthquakes | – | 0.52 / 0.70 (n = 102) |
| … all labelled earthquakes | 0.75 / 0.40 (n = 29) | 0.67 / 0.60 (n = 177) |
| Model versions on HDFS: batch / online | 1 / 2 | 8 / 9 |
| Run time (the whole DAG) | 6.0 min | 37 min |

Both with the placeholder models of section 4, the registry on HDFS and the raw post lines. The week:
run of 2026-12-11, 17:06–17:43 UTC, both models learning only from independent earthquakes
([evidence 13](test_evidence/replay/README.md)). The day: run of the same morning, before that change
(its models learned from the aftershocks too; evidence 10). Every prediction used the batch version
valid at its T0 + 15 (the week used all 8: v1 17 predictions, v2 22, v3 30, v4 29, v5 28, v6 15, v7 14,
v8 22). Earlier runs gave the same features, 29 of 29 and 177 of 177: the night of 10/11.12 (older
placeholder models, posts from the curated table) and the week of 11.12 morning (models learning from all
earthquakes, 38 min, evidence 11).

Before the start, init reported for the week:
- batch v1: 8,783 labels of independent earthquakes known by 2025-12-05 00:00 (last T0 2025-12-02 23:35;
  5,260 labels of aftershocks left out), AUC 0.60 on its training labels, fit in 6.0 s; v8 (valid from
  2025-12-12): 8,870 labels;
- online warm start: 14,460 earthquakes predicted test-then-train, 8,783 labels learned, 20 labels still to
  come, 5,266 aftershocks predicted but not learned, 391 earthquakes without a media label; AUC 0.60
  overall and 0.54 in the last 90 days. In the week it learned 97 more labels and left out the 70 labels
  of aftershocks (8,880 at the end).

On 29, 102 or 177 earthquakes the model scores are only a sanity check, not an evaluation of the models
(that is [model_evaluation.md](model_evaluation.md)). With the aftershocks the scores are higher, as in
the evaluation (its section 4).

A file that NiFi delivers twice shows up as repeats beyond the copies of the raw files (section 3,
point 1). In the night run of 10/11.12 that happened once (seq 218: 4 posts and its clock line), without
any effect on the results. In the runs of 11.12 the stream received exactly the lines the controller
released.

Figure for the report and the presentation (delay of every prediction of the last run):
`python scripts/replay_figures.py` → `docs/report/figures/ms3_replay/replay_prediction_delay.png`.

## 8. Known limitations

1. **Earthquakes are released at T0.** USGS publishes an M4.5+ earthquake minutes after T0, for remote
   ones sometimes later. A live system might not know the earthquake at T0 + 15 yet. The live USGS flow
   keeps the first time an event was seen (`ingest_time_utc`); it could set the release time once
   enough of it has been collected.
2. **Copies of posts.** 31% of the 1.37 million posts in `/raw/bsky` have at least one copy (the
   backfill's time windows overlap). The replay sends the raw lines, copies included: the stream keeps
   the first copy of a `uri`, the batch table the copy of the earliest daily file. Both keep the same
   content: no post has copies with a different `indexedAt`, `createdAt` or text (all of `/raw/bsky`,
   checked on 2026-12-11: 0 of 428,714 posts with copies). A post is released when it was indexed; one
   indexed after T0 + 15 does not count, in the stream and in the batch alike.
3. **Bot verdicts change only at midnight.** The author tables are built by the batch layer for each day;
   the speed layer does not update them within a day. The batch table uses the same daily verdicts.
4. **The delay depends on the replay speed** (section 5). A micro-batch with earthquakes runs a few small
   Spark jobs on one core: about 6–10 s with the batch model's prediction. The first earthquakes after the
   start wait for the stream's first Spark jobs: up to about 25 s.
5. **State lives in the driver.** The posts of the last 25 hours and the online model are in the memory
   of the stream job. After a crash a new run is needed (`reset`). The registry keeps the online model
   once a day, but not the posts.
6. **One Kafka partition.** It keeps the order and is enough for the replay (at most about 20,000 posts a
   day), but it does not scale out.

## 9. Test cases

Evidence: [docs/test_evidence/replay/](test_evidence/replay/README.md).

| ID | Objective | Steps | Expected result | Actual result |
|---|---|---|---|---|
| REP-F-01 | The controller releases data at the right simulated time | `tests/test_replay_controller.py` (5 tests) | posts by `indexedAt`, earthquakes at T0, labels at T0 + 48 h; time windows open on the left; preload of 26 h without labels; one heartbeat per file, last; the clock stops at the end; files written at the replay speed; reset refuses other folders | passed (host and Spark container) |
| REP-F-02 | Models in the replay: test-then-train, registry, the LightGBM path | `tests/test_replay_models.py` (7 tests) | metrics correct on hand-made rows; a label is used only after it arrives; the batch layer and the warm start of the online model learn only from independent earthquakes (an aftershock is predicted, not pending); the version valid at a time is chosen and every format survives saving; the LightGBM format trains, predicts and round-trips; `eda_t60_*` inputs are refused | passed (host and Spark container) |
| REP-F-03 | The speed layer gives the batch features and correct predictions | `tests/test_replay_speed.py` (2 tests; Spark: preload, files in a wrong order, registry on a Hadoop file system) | features equal to the batch table for every earthquake; predicted once, not before T0 + 15; the batch version (Spark ML) chosen by `valid_from`; the online model (River) learns every label of an independent earthquake in time order, the label of an aftershock is counted and not learnt, the aftershock is still predicted; an earthquake computed late still gets the bot verdicts of its whole baseline; copies of posts (in a file, or a file delivered again) are counted and dropped, one post per uri kept | passed (Spark container) |
| REP-F-04 | The model contract: what the batch and online models must meet | `tests/test_model_contract.py` (7 tests), `tests/test_model_contract_spark.py` (6 tests); in CI all tests also in the job `pytest-python38` | inputs known at T0 + 15 (no `eda_t60_*`); one probability per earthquake; batch fit on 15,000 earthquakes ≤ 180 s; online 15,000 steps ≤ 60 s and one prediction ≤ 20 ms; both models survive the registry; the code runs on Python 3.8 | passed (host, Spark container, Python 3.8 image) |
| REP-I-01 | One simulated day through NiFi → Kafka → Spark | the steps of section 6 for 2025-12-08, by hand and as the DAG `seismic_replay_aomori_day` | every step exits 0; the stream ends on the last line | passed by hand (288 files in 240 s, 29 predictions) and as the DAG `seismic_replay_aomori_day` (7 of 7 tasks, 5 min); with the Spark ML and River models: 7 of 7 tasks, 5.7 min, 29 predictions; with the raw post lines: 7 of 7 tasks, 6.0 min |
| REP-I-02 | The demo week in Airflow | DAG `seismic_replay_week` | all 21 tasks succeed | passed: 21 of 21 tasks, 44 min; with the models and the raw post lines (11.12): 21 of 21 tasks, 38 min; week with both models learning only from independent earthquakes (11.12 evening): 21 of 21 tasks, 37 min |
| REP-I-03 | The batch layer hands its model to the speed layer through HDFS | DAG `seismic_replay_aomori_day`; `hdfs dfs -ls -R /models/coverage` | the batch model (Spark ML `PipelineModel`) and its record are on HDFS before the stream starts; one online snapshot per simulated day; every prediction names the batch version it used | passed: `batch/v0001/` (4 stages) and `v0001.json` written at 09:19:46, the stream started at 09:19:51; online `v0001` (warm start) and `v0002` (end of 2025-12-08); 29 of 29 predictions with batch version 1; week: 8 batch versions (one per simulated midnight) and 9 online versions, all 177 predictions with the batch version valid at their T0 + 15; week with both models learning only from independent earthquakes (11.12 evening): the same, 177 of 177 (v1 17 predictions … v8 22) |
| REP-Q-01 | Stream and batch give the same features | `spark_replay_compare.py` | equal in all model columns for every earthquake; none missing, extra or twice | day: 29 of 29; week: 177 of 177; day with the models: first 28 of 29 (an earthquake computed late missed the bot verdicts of its baseline's first day), after the fix in `verdict_days` 29 of 29; day with the raw post lines: 29 of 29; week with the models and the raw post lines: 177 of 177; week with both models learning only from independent earthquakes (11.12 evening): 177 of 177 |
| REP-Q-02 | Predictions keep event time and emission time | `spark_replay_compare.py` | `t0`, `t_features`, `emitted_sim`, `emitted_wall` filled; delay ≥ 0 | day: real 7.5 s median; week: real 6.4 s median; day with the models: real 10.2 s median, 26.3 s max (the first earthquakes wait for the stream's first Spark jobs); day with the raw post lines: real 8.9 s median, 16.1 s max; week: real 9.5 s median, 15.9 s max; week with both models learning only from independent earthquakes (11.12 evening): real 7.5 s median, 14.4 s max |
| REP-Q-03 | No model sees a label before it is known | registry records on HDFS (`v000N.json`), `online_learned` in the predictions | batch v1 trained on T0 + 48 h ≤ start; every version valid from its midnight; online count grows only with arrived labels (of independent earthquakes, after the change) | day: v1 from labels up to 2025-12-05 23:40 (T0); week: 8 batch versions, valid from each midnight 2025-12-05 .. 2025-12-12; v1 from labels with T0 up to 2025-12-02 23:35; day with the models: v1 from labels known by 2025-12-08 00:00 (last T0 2025-12-05 23:40), online count 14,086 → 14,108 (22 labels); week with the models: v1 from 14,043 labels known by 2025-12-05 00:00 (last T0 2025-12-02 23:35), online count 14,043 → 14,210 (167 labels); week with both models learning only from independent earthquakes (11.12 evening): v1 from the 8,783 labels of independent earthquakes known by 2025-12-05 00:00 (5,260 labels of aftershocks left out), v8 from 8,870; online count 8,783 → 8,880 (97 labels learnt, 70 labels of aftershocks not) |
| REP-Q-04 | The stream keeps one copy of every post | `spark_replay_compare.py` (posts) | arrived = repeats + kept; kept = the posts of the batch table indexed in the replay's hours | day: arrived 30,337 lines, repeats 8,298, kept 22,039 = the batch table (22,039); week: arrived 68,026, repeats 19,778, kept 48,248 = the batch table (48,248); week with both models learning only from independent earthquakes (11.12 evening): the same, 68,026 / 19,778 / 48,248 = 48,248 |
