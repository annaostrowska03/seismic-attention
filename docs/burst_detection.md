# MS3: burst detection & reaction delay

Add these files after the previous EDA package. Existing source/data,
online model, filtering rules, CI, Docker and replay are not modified.

## Run

From the repository root, with the existing curated HDFS tables available.

```bash
DOCKER_DEFAULT_PLATFORM=linux/amd64 docker compose exec spark-master \
  /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g \
  --conf spark.sql.catalogImplementation=in-memory \
  /opt/app/scripts/spark_burst_inputs.py --year 2024

uv run python scripts/experiment_burst_detection.py select

# Only AFTER the 2024 frozen.json is produced and reviewed:
DOCKER_DEFAULT_PLATFORM=linux/amd64 docker compose exec spark-master \
  /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g \
  --conf spark.sql.catalogImplementation=in-memory \
  /opt/app/scripts/spark_burst_inputs.py --year 2025

uv run python scripts/experiment_burst_detection.py evaluate

DOCKER_DEFAULT_PLATFORM=linux/amd64 \
uv run python scripts/run_spark_tests.py -k burst
```

Local curated Parquet can be used via `--posts file:///opt/app/...`; the
default USGS path is the existing HDFS history. All output directories
must be new. Use `--output` and `--input-root` for alternative runs;
`evaluate --frozen PATH` consumes the selected configuration. The 2024
export recomputes causal verdicts for place evidence and verifies series
parity with existing EDA when present. 2025 export keeps all prior 2024
author histories and 2024 events arriving in 2025; no old output is changed.

## Protocol frozen in code

- EDA: strong zero inflation and overdispersion, e.g. human 5-minute
  disjoint Fano 67.4 and 10-minute 122.8. Use 5/10 minute STA, 240-minute
  LTA with disjoint blocks excluding the entire current short window.
  STA/LTA uses a 0.2 posts/min pseudocount. Poisson/NB compare upper tails
  with intensity floors of 0.1/min; NB moment fit to local block variance,
  Poisson fallback if variance is not >1.05 times the mean. Robust EWMA
  uses 120-minute half-life and ±3 estimated SD clipping with scale floor.
  These are empirical anomaly scores, not valid independent p-values.
- Common onset gate: >=5 posts (5 min), >=8 (10 min) and >=3 above
  historical mean. Two consecutive qualifying closed minutes confirm;
  exit below half the threshold (STA/LTA at least 1.3) or failed gate for
  three minutes. Pending onset, confirmation, last nonquiet minute and
  close confirmation are distinct; peak uses individual minute counts.
  Baselines always advance causally (no threshold-dependent freezing).
  Large persistent bursts may affect the rolling reference. Open bursts
  at cutoff remain right-censored.
- H1 2024 calibrates each method/window/series threshold to one alarm
  per equivalent control day (sum of eligible minutes /1440), with
  a small threshold grid and up to two refinements. Controls exclude
  +/-60 minutes around catalog M4.5+ events, study edges and first-day
  warmup. These are control ALARMS, not known false positives.
- H2 2024 validates the locked H1 thresholds, using a common synthetic
  plan and the same catalog opportunities for all methods/series.
  Choose one window per method and series, preferring control budget
  within ±30%; within budget maximize extra injection detection fraction,
  then uniquely assigned quake fraction by 15 minutes, budget proximity
  and smaller window. If none are within budget use closest rate first
  and report budget_matched=False. Comparisons outside the band are not
  equally calibrated. Pick the primary method on human only using the
  same ranking; keep 12 finalists for comparative evaluation.
- Synthetic: 80 deterministic randomly positioned separated injections
  into the recorded control background (8/20/50/100 added posts,
  5/10 min duration, rising or flat count profile). Identical added counts
  to all three series, at least 6h apart; compare clean background vs
  injected, detect only new onsets by 15 min and report paired baseline
  coincidence, extra detection and delay. The synthetic acts on the
  available-count stream; it does not simulate bot classifier behavior.
- 2025 runs the exact frozen config incl. all 12 comparative baselines,
  with online adaptation and 2024 warm history; no recalibration.
  New synthetic locations use a fixed separate seed. Control rate may
  naturally differ in 2025. Do not select or tune again based on 2025.

## Assignment

Quake catalog uses the project's existing latest USGS records, matching
simulated T0 availability (not historical USGS revision timestamps).
At confirmation consider known earthquakes within the previous 60
minutes whose T0 precedes the first qualifying minute's end. A single
candidate receives temporal association only; multiple candidates need
at least two distinct matching authors and a lead of at least two over
the runner-up. Reuse project's place-name regex and count only posts
created after the candidate and available by the confirmation, inside
the STA/onset-confirmation support. Sparse place evidence has hashed
author IDs, no post text; deduplicate authors over the entire support.
Shared place names remain ambiguous unless there is a clear lead.
Unmatched or ambiguous bursts are retained, not forced onto events.
New quakes during an existing burst are marked ongoing rather than
retroactively assigned. No GDELT label is used.

Reaction delay = confirmation time minus exact USGS T0, not peak or
onset. Minute granularity, client clock uncertainty and catalogue
revisions limit causal claims. Every quake gets one row (earliest
unambiguous assignment, or censored/ambiguous/ongoing); exclude final
60 minutes of each scoring period for comparable follow-up. Plot fraction
of all eligible quakes assigned by 15/60 min and delay CDF using all
opportunities as denominator; conditional delay median/IQR also saved.

## Integration API

```python
from seismic_attention.burst_detection import Config, BurstDetector, attribute
detector = BurstDetector(Config(**frozen["primary"]["config"]))
update = detector.step(utc_epoch_minute_end, count)  # contiguous, include zeros
if update.started:
    # Supply only quakes and matching-author evidence known at this moment.
    attribution = attribute(update.started, known_quakes, matching_author_counts)
if update.ended:
    # Persist final end/peak/posts along with the already assigned quake.
    pass
```

Only production module required in replay, not experimental scripts.
State is bounded by the fixed historical windows, pickle-compatible.
The simulation clock must supply complete minutes, not partial batches;
the actual replay emission delay is not included in this standalone study.

## Outputs

`data/processed/eval/burst_detection/inputs/{2024,2025}/`: dense minute
counts, unique earthquake catalog, sparse place_matches, manifest.
`selection-2024/`: H1 calibration, H2 validation, results, frozen.json.
`final-2025/`: frozen_used.json, results. Both save burst/quake/injection
details and four PNGs (budget, synthetic detection, reaction-delay CDF,
15/60min fractions). Outputs are independent of official model evaluation.
