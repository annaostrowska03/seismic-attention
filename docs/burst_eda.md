# MS3 — burst detection: preparation and EDA (2024 only)

## Run

From the repository root, with the existing HDFS curated Bluesky posts and
the Spark services available (no new ingestion or model evaluation needed):

```bash
DOCKER_DEFAULT_PLATFORM=linux/amd64 docker compose exec spark-master \
  /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g \
  --conf spark.sql.catalogImplementation=in-memory \
  /opt/app/scripts/spark_burst_data.py

uv run python scripts/burst_eda.py

DOCKER_DEFAULT_PLATFORM=linux/amd64 \
  uv run python scripts/run_spark_tests.py -k 'burst_data or burst_eda'
```

If curated posts already exist locally, use the same Spark command with
`--posts file:///opt/app/data/processed/bsky/posts` (adjust to the actual
path). Input must be the full deduplicated **posts** Parquet, not
`posts_clean`, `minute` or `model_table`. For another output directory,
pass `--output /opt/app/data/processed/eval/burst_detection/2024-run2` to
Spark, and `--input data/processed/eval/burst_detection/2024-run2` to EDA
on the host. Existing output directories are not overwritten. If a failed
run leaves partial outputs, use a new directory. No Hive/HDFS writes.

## Definitions

- A post is from the project's curated deduplicated in-period events. Only
  event timestamps in [2024-01-01, 2025-01-01) UTC are considered.
- Availability is conservatively `max(t_event, indexed_ts)`; indexing time
  is the historical proxy for visibility, not measured ingest latency.
  Missing index time is not evidence of availability. Posts available at
  or after 2025-01-01 are excluded from the series.
- Counts belong to the minute [m, m+1 min) of availability. Such a minute
  is eligible for a detector only at its end. There are 527,040 UTC
  minutes in leap year 2024. Zero means no recorded post, not independent
  proof the upstream collection was working. We do not change the
  existing upstream timestamp or keyword rules.
- `all`: all unique available posts; `no_bots`: not flagged as bots;
  `human`: not flagged as bots and not flagged unrelated. As in the
  project, unknown authors and null exclusion flags are not exclusions.
  These are rule-based proxies, not verified account identities.
- `is_clean` is timestamp quality, not bot filtering. It is not applied
  to just one series; its count is in the audit.
- Preserve the original event-day verdict policy (including when a late
  post becomes available on a later day). The new causal audit history
  uses only posts whose availability predates that event day's midnight.
  Normalization, thresholds, template counts and active-day meaning
  (distinct original event dates) are unchanged; `rules.add_verdicts` and
  `quake_features.label_posts` are reused. Existing code is untouched.
  At the study start no pre-2024 author history is present.
- The existing retrospective `verdict_history` is computed for comparison
  only. Late-indexed 2024 event records can appear in that **audit** even
  if they were unavailable at year's end; they never enter the exported
  counts before availability. No 2025 event cohort is evaluated.

## Outputs

Under `data/processed/eval/burst_detection/2024/`:

- `minute_counts/part-*.csv`: minute, all, no_bots, human.
- `audit_summary.json`: counts and index-lag quantiles (indexed minus
  curated event time; not necessarily original client creation time),
  minute/day shifts, event-year vs available-year counts, author-days
  containing unavailable history, verdict flips by direction and number
  of affected posts/authors/minutes. `sum_unavailable_history_over_author_days`
  can count a given delayed post more than once across snapshots. Clock
  comparison uses the same visible cohort for both clock conventions.
- `daily_index_audit/part-*.csv`: audit grouped by UTC EVENT day.

Under `eda/`: 6 numerical CSV tables and 7 PNG figures. EDA compares complete
trailing windows 1/5/10/15 min (detector inputs) and disjoint windows aligned
to midnight (for dispersion without mechanically overlapping samples).
Width 1 has identical rolling and disjoint sums. Variance uses ddof=0.
Fano = variance/mean; undefined at zero mean. Poisson reference zero
fraction exp(-mean) is descriptive, not a model test. Pooled overdispersion
can reflect nonstationarity; inspect daily and monthly disjoint statistics.
ACF is computed on original minute counts, centered and normalized by the
full series sum of squared deviations, through 7 days; no circular wrap.
Hourly seasonality is UTC, not local epicentre time.

The detector settings are not selected here. The data are retrospective EDA
of the 2024 development year; no detector or replay integration and no changes
to the production model, existing bot filtering, or Docker configuration.
