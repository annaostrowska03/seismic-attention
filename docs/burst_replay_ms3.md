# MS3 — Burst detection and reaction delay (frozen configuration)

## Selection and held-out results

The selected detector is **human + Poisson**, fixed on 2024 without further
tuning. Short window: 5 min; long baseline: 240 min in disjoint 5-minute
blocks ending before the short window; entry score 3 (-log10 of the upper
Poisson tail); exit score 1.5; two consecutive high scores to confirm, three
quiet scores to close. The existing detector's low-count/excess gate and
minimum-rate handling are unchanged. EWMA's shared half-life setting remains
120 min; it does not determine the Poisson score.

Previously reported experiment output (not recomputed here):

| Metric | 2024 validation (H2) | Frozen 2025 |
|---|---:|---:|
| Alarms / equivalent control day | 1.2486 | 1.5162 |
| Synthetic new-burst recall | 88.75% | 83.75% |
| Earthquakes with assigned detection within 15 min | 2.23% | 1.86% |
| Earthquakes with assigned detection within 60 min | 4.20% | 3.73% |
| Median detection delay, assigned events (min) | 11.32 | 15.02 |

These are measures of detected **Bluesky attention**, not earthquake
detection recall. Alarms outside earthquake windows are control alarms, not
verified false positives. Synthetic detection recall is not real-event
recall. The median is conditional on assignment, not a population-wide
reaction time. The 2025 observations do not select parameters.

## Replay semantics

* The new adapter is optional, enabled by a local marker `input/enable_bursts`
  before starting the speed layer. With no marker, existing replay behavior
  is unchanged. No model, registry, official bot table or CI changes.
* Use existing parsed flags, URI deduplication and confirmed controller
  heartbeat. Count only posts with usable timestamps, bucketed by
  `max(t_event, indexed_ts)`, in UTC half-open intervals [m, m+1). The
  detector sees the count at m+1. Advance through each complete minute,
  including zero counts. Future-available posts stay pending.
* The human flag reuses the existing filtering rules (not a bot and not
  unrelated). To reproduce the experiment, the separate causal verdict
  export uses the event day's midnight and only posts available strictly
  before that midnight. The normal replay model features continue using
  their original author tables. The causal export contains only bot
  author/day records and a manifest; it is an ignored local data artifact.
* Warm-start the identical detector from the 2024-01-01 chronological
  historical prefix, stopping 25 h before replay start (or study start).
  Continue via the existing 26 h replay preload, not by reading future
  historical counts. Any still-active pre-start burst is flagged warm_start,
  not counted as a new alarm.
* At confirmation, candidates are known M4.5+ earthquakes within the
  previous hour and strictly before burst onset. A unique temporal candidate
  is assigned; multiple candidates need at least two distinct matching
  human authors and a lead of at least two over the runner-up. Otherwise
  attribution is ambiguous. Evidence uses the same geographical place
  terms and only posts available by confirmation, created after the candidate
  quake, within the support window. No future peak/end information is used
  in attribution. End/peak updates do not retrospectively reassign.
* Reaction delay is (confirmation minute end - USGS T0) / 60 seconds.
  The first assigned alarm determines each earthquake's delay. Pending
  follow-up, ongoing earlier burst, ambiguity and no assignment are distinct.
  Burst records also report confirmed heartbeat time and its extra delay
  since logical detection; this is not wall-clock processing latency.
* Retain a single atomically replaced pickle snapshot (trusted local data)
  per run including detector, pending posts, processed minute cursor and
  output identities. Derived JSONL snapshots are atomically replaced through
  the existing JsonlSink, not appended repeatedly. On adapter restore the
  snapshots are regenerated and replayed minutes ignored. The surrounding
  replay driver still has its original restart limitation (model, heartbeat
  and other state are not all persisted); a full driver crash requires a new
  reset/replay, or reconsuming its input from the beginning with its original
  state. This is not a new exactly-once Kafka checkpoint for all replay.
* Historical and streaming parity is checked by independently running the
  same frozen detector over the existing historical minute series, including
  warm history. Compare all minute counts, burst IDs and fields, and
  point-in-time attribution. No readjustment against holdout data.
* As in the original replay, quakes are released at recorded T0; historical
  USGS catalogue revisions and actual publication delay are limitations.
  The burst detector itself is independent of earthquakes and labels.

## Files and execution

Prerequisites: the existing burst EDA and experiment modules, 2024 and 2025
`data/processed/eval/burst_detection/inputs/<year>/` exports, and the normal
replay stack and data. Unpack the new files at the repository root. Review
and apply the separately supplied speed-layer patch:

```bash
git apply --check replay-speed.patch
git apply replay-speed.patch
```

Generate the causal author-day verdict input once (does not run detectors or
train models; refuses an existing output directory):

```bash
export DOCKER_DEFAULT_PLATFORM=linux/amd64
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' --driver-memory 2g \
  --conf spark.sql.catalogImplementation=in-memory \
  /opt/app/scripts/spark_burst_replay_verdicts.py
```

Run the short one-day replay using the existing pipeline. Reset replaces
previous replay artifacts (including HDFS replay results/registry managed by
the existing controller); archive any required prior replay outputs first.
The offline evaluation and burst experiment outputs are not reset.

```bash
docker compose --profile replay up -d airflow
if [ -d data/processed/replay/out ]; then
  cp -a data/processed/replay/out "data/processed/replay-out-backup-$(date +%Y%m%d-%H%M%S)"
fi

A="docker compose --profile replay exec -T airflow"
$A python3 /opt/app/scripts/replay_controller.py reset --start 2025-12-08 --days 1
$A spark-submit --conf spark.cores.max=2 /opt/app/scripts/spark_replay_batch.py init
touch data/processed/replay/input/enable_bursts
$A python3 /opt/app/scripts/replay_controller.py start-stream
$A python3 /opt/app/scripts/replay_controller.py preload
$A python3 /opt/app/scripts/replay_controller.py advance --until 2025-12-09
$A python3 /opt/app/scripts/replay_controller.py finish
$A spark-submit --conf spark.cores.max=2 /opt/app/scripts/spark_replay_compare.py
uv run python scripts/compare_burst_replay.py
```

New outputs in `data/processed/replay/out/`:

* `bursts.jsonl`: one record per alarm, updated on closure.
* `burst_reactions.jsonl`: one row per earthquake in replay.
* `burst_minutes.jsonl`: availability-minute count diagnostics, including
  warm preload (UTC epoch minute at right end).
* `burst_state.pkl`: trusted replay add-on state, not for Git.
* `burst_compare.json`: parity check, expected `ok: true`, zero discrepancies.

Tests:

```bash
DOCKER_DEFAULT_PLATFORM=linux/amd64 uv run python scripts/run_spark_tests.py -k 'burst or replay_speed'
DOCKER_DEFAULT_PLATFORM=linux/amd64 uv run python scripts/run_spark_tests.py
```

The new adapter tests exercise retry, pickle restoration, empty minutes,
availability timestamps, stale/duplicate data, filtering, warm start,
attribution and comparison against a direct historical detector. No new
dependencies or River-specific API. The new adapter tests were run on fixture
data; the real HDFS/Kafka/Docker replay and GitHub Actions must still be
verified in the target environment. Do not mark the parity test passed
until the actual replay comparison reports success.
