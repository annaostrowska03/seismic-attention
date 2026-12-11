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
| Batch layer | author tables `until=<day>`, a batch model version per day, the online model's warm start | [spark_replay_batch.py](../scripts/spark_replay_batch.py), [models.py](../src/seismic_attention/replay/models.py), [registry.py](../src/seismic_attention/replay/registry.py) |
| Serving layer | predictions on HDFS + Hive table `seismic.replay_predictions` (Cassandra later) | [serving.py](../src/seismic_attention/replay/serving.py) |
| Orchestration | Airflow DAG: init → stream → one task per simulated day → checks | [seismic_replay.py](../airflow/dags/seismic_replay.py) |
| Checks | stream vs batch features, delays, model scores | [spark_replay_compare.py](../scripts/spark_replay_compare.py) |

The two models are **placeholders** (section 4). They show that the pipeline works; the real models of
the team replace them through the model registry, without changes to the stream.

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
  -> data/processed/replay/registry (model versions)  ------------> read by the stream
```

Everything runs in the Docker stack. The Spark driver of the stream runs in the `airflow` container
(the executors on the Spark worker). Local files are in `data/processed/replay/`, which is not in Git:
`input/` (from the batch layer), `inbox/` (for NiFi), `tmp/` (files being written), `registry/`,
`out/` (logs, status, results) and `state.json` (the clock).

## 2. Controller: the simulated clock

What is released, and when:

| Line | Released at | Why |
|---|---|---|
| a post (a JSON line with the fields of the raw Bluesky files) | its `indexedAt` | the post becomes visible when Bluesky indexes it; the feature table counts posts the same way |
| `{"quake": {...}}` (id, T0, magnitude, place, coordinates) | T0 | see limitation 1 in section 8 |
| `{"label": {...}}` (id, `covered`) | T0 + 48 h | the media label needs 48 hours of GDELT articles |
| `{"replay": {"seq", "clock", "wall", "end", ...}}` | last line of every file | "everything up to `clock` is here" |

- **Input** (`spark_replay_batch.py init`, section 4):
  - `input/posts.tsv`: posts from the curated table (`/curated/bsky/posts`) indexed from 26 h before the
    start to the end.
  - `input/quakes.jsonl`: the earthquakes of the feature table.
  - `input/labels.jsonl`: labels that become known during the replay.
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
   same excluded words). The driver keeps the posts of the last 25 hours (24 h baseline + 15 minutes +
   margin).
2. **Clock.** The stream's clock is the newest heartbeat whose predecessors (`seq`) have all arrived.
   If a file is late or lost, the clock waits instead of moving past missing data. A lost file is
   therefore visible (the run does not finish), never silent. A repeated file changes nothing (NiFi
   delivers at least once): posts are kept by `uri`, earthquakes by `id` and clock lines by `seq`, and a
   repeated label finds no input left to learn from.
3. **Features.** When the clock passes T0 + 15 of an earthquake, its features are computed with
   `features_at`, the same Spark function that builds the batch table
   ([bluesky_features.md](bluesky_features.md), section 4). The bot verdicts are those of the post's day,
   from the batch layer's author tables `until=<day>`. Earthquakes due in the same micro-batch are
   computed together.
4. **Predictions.**
   - Batch model: the version valid at T0 + 15 (the newest with `valid_from` ≤ T0 + 15).
   - Online model: its current state.
5. **Labels.** A label arriving at T0 + 48 h teaches the online model (test-then-train: every earthquake
   is predicted before its label is known). At equal times the label comes first, because it is known at
   that moment. Inputs of earthquakes predicted before the start come from `input/pending.json`.
6. **Snapshot.** Once per simulated day the online model's state is saved to the registry.

The stream ends after the controller's last line, or when `out/stop` exists (a failed Airflow task
creates it). It writes `out/stream_status.json` after every micro-batch and `out/stream_summary.json` at
the end. It uses one core (`spark.cores.max=1`); the Spark worker has 2, and the batch layer gets the
other.

## 4. Batch layer and models

`spark_replay_batch.py init`, before day 1:
- empties the HDFS outputs of an earlier run (predictions, stream features, checkpoint);
- writes the controller's input (section 2);
- writes the author tables `until=` the start day and the 2 days before. The posts in memory at the
  first earthquakes reach back 25 hours. Existing tables are kept: they depend only on the date;
- trains **batch model v1** on the labels known at the start (T0 + 48 h ≤ start; for the week:
  earthquakes with T0 before 3 December 00:00);
- builds **online model v1** with a warm start: test-then-train over 2024-01-01 .. start, every label
  arriving 48 h after T0. So on day 1 the online model has already learned about 14,000 labels and does
  not guess;
- saves the inputs of the earthquakes whose labels arrive only during the replay (`pending.json`).

`spark_replay_batch.py day --day D` runs at every simulated midnight, between day N−1 and day N. It writes
the author table `until=D` and batch model version N, valid from D 00:00, trained on the labels known
then. The simulated clock stands still while it runs.

**Placeholder models** (pure Python: the Spark image has no numpy):

| | Batch | Online |
|---|---|---|
| Model | logistic regression, L2 (1.0), Newton steps, standardised inputs | logistic regression with AdaGrad (rate 0.3, L2 1e-4) and running mean/variance; `predict_proba_one` / `learn_one` as in River |
| Trained | from scratch at every simulated midnight, on all labels known then | one label at a time, when it arrives |
| Inputs | magnitude, log(1 + `t15_posts`), log(1 + `t15_lift`) (NULL → 0), log(1 + `t15_posts_place`), log(1 + `t0_posts_60m`), `t15_concurrent_quakes` (at most 10) | the same |

**Model registry**: `data/processed/replay/registry/<batch|online>/v000N.json` and an `index.json` with
`valid_from` and the training numbers. The real models only have to be saved in the same format
(or `models.load_model` extended): the stream picks them up by `valid_from`.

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
- later: Cassandra (#23). `serving.CassandraSink` has the same `write(rows)`. A suggested table:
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
| `seismic_replay_week` | 2025-12-05 .. 12 (8 days) | 44 min (section 7) |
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

Do not run `scripts/run_spark_tests.py` during a replay. Its container also answers to the name
`spark-master`, and jobs can then fail with "Failed to connect to spark-master".

## 7. Checks and results

`spark_replay_compare.py` (the last task) writes `out/compare.txt` and `out/compare.json`. It checks:
1. **Stream vs batch.** The features the stream computed (`hdfs:///replay/stream_features`) against the
   batch table, column by column. NULLs must match; place names are compared as sets.
2. **Completeness.** Every earthquake with T0 + 15 inside the replay is predicted, exactly once.
3. **Delays.** `latency_sim_min` and `latency_real_s`: median, 90th percentile, maximum.
4. **Model scores.** Both models, on the replay's earthquakes whose label is known. Every earthquake
   was predicted at T0 + 15, long before its label.
5. **Hive.** It creates `seismic.replay_predictions` and counts its rows.

| | One day (2025-12-08) | Demo week (2025-12-05 .. 12) |
|---|---|---|
| Released: posts / earthquakes / labels | 22,039 / 31 / 22 | 48,248 / 177 / 167 |
| Earthquakes predicted / expected | 29 / 29 | 177 / 177 |
| Stream = batch (all model columns) | 29 of 29 | 177 of 177 |
| Delay, real seconds: median / p90 / max | 7.5 / 14.1 / 15.1 | 6.4 / 8.4 / 10.9 |
| Delay, simulated minutes: median / p90 | 42.8 / 83.1 | 38.4 / 51.2 |
| Batch model: AUC / log loss | 0.70 / 0.41 (n = 29) | 0.65 / 0.58 (n = 177) |
| Online model: AUC / log loss | 0.78 / 0.42 (n = 29) | 0.63 / 0.61 (n = 177) |
| Model versions: batch / online | 1 / 2 | 8 / 9 |
| Run time | 4.5 min (+ 4 min init) | 44 min (the whole DAG) |

Before the start, init reported for the week:
- batch v1: 14,043 labels known by 2025-12-05 00:00 (last T0 2025-12-02 23:35), AUC 0.66 on its training labels;
- online warm start: 14,043 labels learned while predicting 14,460 earthquakes; test-then-train AUC 0.67 overall and 0.61 in the last 90 days.

On 29 or 177 earthquakes the model scores are only a sanity check, not an evaluation of the models.

In the week NiFi delivered one file twice (seq 218: 4 posts and its clock line; the NiFi log shows no
error at that time). The results are not affected (section 3, point 2); only the stream's counter shows
48,252 received post lines for 48,248 posts.

Figure for the report and the presentation (delay of every prediction of the last run):
`python scripts/replay_figures.py` → `docs/report/figures/ms3_replay/replay_prediction_delay.png`.

## 8. Known limitations

1. **Earthquakes are released at T0.** USGS publishes an M4.5+ earthquake minutes after T0, for remote
   ones sometimes later. A live system might not know the earthquake at T0 + 15 yet. The live USGS flow
   keeps the first time an event was seen (`ingest_time_utc`); it could set the release time once
   enough of it has been collected.
2. **Posts come from the curated table** (one row per post), not from the raw daily files. Duplicates in
   the raw files are not replayed, so the stream sees exactly the posts the batch table saw. A post is
   released when it was indexed; one indexed after T0 + 15 does not count, in the stream and in the batch
   alike.
3. **Bot verdicts change only at midnight.** The author tables are built by the batch layer for each day;
   the speed layer does not update them within a day. The batch table uses the same daily verdicts.
4. **The delay depends on the replay speed** (section 5). A micro-batch with earthquakes runs a few small
   Spark jobs on one core: about 5–8 s, more for the first ones after the start.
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
| REP-F-02 | Placeholder models, test-then-train and the registry | `tests/test_replay_models.py` (7 tests) | both models learn a known rule (AUC close to the true one) and survive saving; a label is used only after it arrives; the version valid at a time is chosen; metrics correct on hand-made rows | passed (host and Spark container) |
| REP-F-03 | The speed layer gives the batch features and correct predictions | `tests/test_replay_speed.py` (Spark: preload and files in a wrong order) | features equal to the batch table for every earthquake; predicted once, not before T0 + 15; batch version by `valid_from`; online model learns every label in time order | passed (Spark container) |
| REP-I-01 | One simulated day through NiFi → Kafka → Spark | the steps of section 6 for 2025-12-08, by hand and as the DAG `seismic_replay_aomori_day` | every step exits 0; the stream ends on the last line | passed by hand (288 files in 240 s, 29 predictions) and as the DAG `seismic_replay_aomori_day` (7 of 7 tasks, 5 min) |
| REP-I-02 | The demo week in Airflow | DAG `seismic_replay_week` | all 21 tasks succeed | passed: 21 of 21 tasks, 44 min |
| REP-Q-01 | Stream and batch give the same features | `spark_replay_compare.py` | equal in all model columns for every earthquake; none missing, extra or twice | day: 29 of 29; week: 177 of 177 |
| REP-Q-02 | Predictions keep event time and emission time | `spark_replay_compare.py` | `t0`, `t_features`, `emitted_sim`, `emitted_wall` filled; delay ≥ 0 | day: real 7.5 s median; week: real 6.4 s median |
| REP-Q-03 | No model sees a label before it is known | registry `index.json`, `online_learned` in the predictions | batch v1 trained on T0 + 48 h ≤ start; every version valid from its midnight; online count grows only with arrived labels | day: v1 from labels up to 2025-12-05 23:40 (T0); week: 8 batch versions, valid from each midnight 2025-12-05 .. 2025-12-12; v1 from labels with T0 up to 2025-12-02 23:35 |
