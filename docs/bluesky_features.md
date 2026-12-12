# Bluesky features per earthquake

One row per earthquake of the study period (2024–2025, M4.5+, 14,956 earthquakes): how Bluesky reacted
before T0 and in the first 15 minutes after it. The table is the Bluesky input of the batch model (Anna)
and of the replay. The same Spark function computes it in batch and in the stream.

Code: [src/seismic_attention/bsky_features/](../src/seismic_attention/bsky_features/), job
[scripts/spark_bsky_features.py](../scripts/spark_bsky_features.py).

## 1. Where it is and how to join it

| Hive table (db `seismic`) | HDFS location | Format | Rows | Key |
|---|---|---|---|---|
| `bsky_quake_features` | `/curated/bsky/quake_features` | Parquet (external table) | 14,956 | `id` (USGS event id) |

The earthquakes are those of `seismic.coverage_labels` (USGS `type = earthquake`, T0 in the study
period): the job checks that both tables have exactly the same `id`s. Join on `id`:

```python
labels = spark.table("seismic.coverage_labels")
bsky = spark.table("seismic.bsky_quake_features").drop("t0", "place_terms")
model_columns = [c for c in bsky.columns if c.startswith(("t0_", "t15_"))]  # never eda_t60_*
train = (labels.where("covered IS NOT NULL AND NOT aftershock")
         .join(bsky, "id")
         .where("window_complete"))
```

```sql
SELECT l.id, l.covered, b.t0_base_per_min, b.t15_posts, b.t15_lift, b.t15_posts_place
FROM seismic.coverage_labels l
JOIN seismic.bsky_quake_features b ON b.id = l.id
WHERE l.covered IS NOT NULL AND NOT l.aftershock AND b.window_complete;
```

Train and evaluate without aftershocks (`aftershock` = a stronger or equal earthquake within 250 km in
the 48 h before), as in MS2: articles about the main shock name the same place, so an aftershock looks
covered, and posts about the main shock can look like a reaction to the aftershock
([model_evaluation.md](model_evaluation.md), section 4). Predict them all the same.

Use `window_complete` to drop (or flag) the earthquakes whose 24 hours before T0 start before
2024-01-01 or whose 15 minutes end after 2025-12-31. These are 49 earthquakes, all on 2024-01-01: their
`t0_*` values are too low (the Noto M7.5 at 07:10 UTC gets `t15_lift` = 1,394 from 7 hours of baseline).

## 2. Columns

"Known at" says when a live system has the value: at T0 (before the earthquake) or at T0+15 min.
Columns starting with `eda_t60_` are for the exploratory analysis only. They use the first hour after
T0, so they are known only at T0+60 min and must not be model features.

| Column | Type | Known at | Meaning |
|---|---|---|---|
| `id` | string | – | USGS event id, the key |
| `t0` | timestamp | – | origin time from USGS (UTC); all windows start from it |
| `window_complete` | boolean | – | the 24 h before T0 and the 15 min after it lie inside the study period |
| `t0_base_per_min` | double | T0 | usual level: human posts per minute in the 24 h before T0 |
| `t0_posts_60m` | bigint | T0 | human posts in the hour before T0 (an ongoing conversation, e.g. a sequence of earthquakes) |
| `t15_posts_all` | bigint | T0+15 | all posts in [T0, T0+15 min), before removing bots and unrelated posts |
| `t15_posts` | bigint | T0+15 | human posts in [T0, T0+15 min) |
| `t15_authors` | bigint | T0+15 | different authors of these human posts |
| `t15_lift` | double | T0+15 | `t15_posts / (15 × t0_base_per_min)`: how many times more than usual; NULL if the baseline is 0 |
| `t15_peak_per_min` | bigint | T0+15 | most human posts in one minute of the window |
| `t15_peak_minute` | int | T0+15 | the first minute with that many posts (0 = [T0, T0+1 min)); NULL without posts |
| `t15_posts_place` | bigint | T0+15 | human posts that name the place of the earthquake (section 3) |
| `t15_concurrent_quakes` | bigint | T0+15 | other earthquakes of the table with T0 at most 15 min apart |
| `eda_t60_posts_all` | bigint | T0+60 | as `t15_posts_all`, for [T0, T0+60 min) — EDA only |
| `eda_t60_posts` | bigint | T0+60 | as `t15_posts` — EDA only |
| `eda_t60_peak_per_min` | bigint | T0+60 | as `t15_peak_per_min` — EDA only |
| `eda_t60_peak_minute` | int | T0+60 | as `t15_peak_minute` (0–59) — EDA only |
| `eda_t60_posts_place` | bigint | T0+60 | as `t15_posts_place` — EDA only |
| `place_terms` | array&lt;string&gt; | – | the place names used for `*_posts_place`; for checking, not a feature |

**Posts** are the unique posts of the study period (`seismic.bsky_posts`, `in_period`). Their time is
`t_event` ([bluesky.md](bluesky.md), section 5).

**Visible posts only.** A window counts only the posts that Bluesky had indexed at the moment the value
becomes known: `indexed_ts <= T0` for `t0_*`, `<= T0+15 min` for `t15_*` and `<= T0+60 min` for
`eda_t60_*`. The replay releases posts by `indexedAt`, so it sees the same posts.

**Human post:** the author is not a bot and the text has no exclusion term (`unrelated_candidate`).
The bot verdict is the one the author table had at the start of the post's day, i.e. computed only from
posts of earlier days ([bot_filter.md](bot_filter.md); `bot_filter/history.py`). Taking the table of the
whole period would let the model know which accounts turn out to be bots later. The replay rebuilds the
author table at every simulated midnight, which gives the same verdicts. The evaluation of the filter
itself (BOT-E-01) still uses the table of the whole period, as fixed in its protocol. On 2024-01-01
no author has earlier posts, so no post of that day counts as a bot post (on 2 January there are already
692 bot posts). The 49 earthquakes of 1 January have `window_complete = false`
anyway; earthquakes of 2 January still have part of 1 January in their 24-hour baseline.

**Not used:** likes and reposts (counts from the download day, i.e. from the future), and the author's
profile.

**One post, several earthquakes.** Posts are not assigned to a single earthquake. In a sequence every
earthquake gets the posts of the whole sequence: after the Kamchatka M8.8 (2025-07-29 23:24) 26 more
M4.5+ earthquakes followed within 35 minutes, and each has 266–588 human posts in its 15 minutes, more
than the main shock itself (79; the reaction to it peaked only in minute 14). In the same way an M4.7
aftershock 2 minutes after the M7.0 off Cape Mendocino has more posts (1,926) than the main shock
(1,691). `t0_posts_60m` and `t15_concurrent_quakes` show such cases to the model.

## 3. Place names (`t15_posts_place`)

A post counts if its lower-case text contains one of the earthquake's place names. Latin-script names
must match whole words ("nara" does not match "narrative"); Japanese names match anywhere. The names
come from three sources, all offline ([places.py](../src/seismic_attention/bsky_features/places.py),
[place_names.json](../src/seismic_attention/bsky_features/place_names.json)):

1. The USGS place text, split by Anna's `parse_place` ([usgs.md](usgs.md)): the words of the place name
   and region, without generic words ("south", "islands", "prefecture", …) and words under 4 letters.
2. Japan: the 2 prefectures whose capitals are nearest to the epicentre, if within 400 km: name in kanji
   and romaji and the region (東北, 関東, 北陸, …). Posts in Japanese name the prefecture and the region,
   rarely the country: of the 4,278 human posts in the 15 minutes after the Aomori M7.6, 498 contain
   青森, 186 東北, 43 日本 and 30 "japan" (`scripts/spark_bsky_figure_data.py`, matched as here).
3. 44 countries and regions found in the USGS place text (Japan, Russia, Kamchatka, Türkiye, Chile, …)
   with their names in en, ja, tr, es, pt, de, fr, it and id.

14,016 of the 14,956 earthquakes get at least one name. Limitations: towns and other places in Japanese
(八戸, 能登) or in other scripts are missing; an earthquake far from the coast named only by a nearby
town gets few names. The 2 nearest prefectures are not always the ones people name: after the Aomori
M7.6, 149 human posts named 北海道 (Hokkaido), whose capital Sapporo is only the 3rd nearest. Regions
are only in kanji (東北, not "tohoku": 3 posts). A gazetteer such as GeoNames (place names in many
languages near the epicentre) is planned for MS4.

## 4. Batch and stream

The batch job calls `quake_features()` once for all earthquakes. In the replay the stream job keeps the
posts it has received and, when the simulated clock passes T0+15 min, calls the same function for that
earthquake (`stream.features_at`). The bot verdicts then come from the author tables that the batch
layer writes every simulated midnight (`spark_bot_filter.py --until DAY`), which equal the verdict
history (test BSF-F-01). The stream leaves out the `eda_t60_*` columns, which need the first hour.

Test BSF-Q-02 runs Spark Structured Streaming on Parquet files (one file per micro-batch, posts in
`indexed_ts` order, the clock = the latest `indexed_ts` received) and compares the result with the batch
table: all features are equal for every earthquake. The comparison on the full replay is in the replay
documentation.

## 5. How to run

```bash
# feature table -> hdfs:///curated/bsky/quake_features + Hive table seismic.bsky_quake_features,
# control numbers -> data/processed/bsky_features_summary.json (about 2 min)
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bsky_features.py

# local copy for the exploratory analysis (data/processed is not in Git)
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bsky_features.py \
    --output file:///opt/app/data/processed/bsky/quake_features --no-hive \
    --summary-file /opt/app/data/processed/bsky_features_summary_local.json

# tests (Spark tests need Java; this runs them in the Spark container)
python scripts/run_spark_tests.py -k "bot_history or bsky_places or bsky_features or features_stream"
```

In Git Bash, prefix the `docker compose exec` commands with `MSYS_NO_PATHCONV=1`.

## 6. Control numbers (2024–2025)

Source: `data/processed/bsky_features_summary.json` from the job on HDFS (2026-12-11, 125 s).

| Number | Value |
|---|---|
| earthquakes (rows) | 14,956 |
| `id`s missing in `coverage_labels` / labels missing here | 0 / 0 |
| `window_complete` | 14,907 |
| earthquakes with at least one human post in the 15 min | 14,249 |
| earthquakes with place names / with a post naming the place | 14,016 / 2,681 |
| posts in all 15-min windows: all / human | 763,810 / 467,865 (61.3%) |
| median `t0_base_per_min` / median `t15_posts` / 99th percentile `t15_posts` | 0.48 / 6 / 711 |

The largest reactions (human posts in the first 15 minutes):

| `id` | T0 (UTC) | M | USGS place | `t15_posts_all` | `t15_posts` | `t15_posts_place` | `t15_lift` |
|---|---|---|---|---|---|---|---|
| us6000rtdt | 2025-12-08 14:15 | 7.6 | 2025 Aomori Prefecture, Japan Earthquake | 4,581 | 4,278 | 746 | 495.4 |
| nc75001903 | 2024-12-05 18:46 | 4.7 | 53 km WNW of Petrolia, CA (2 min after the M7.0 offshore Cape Mendocino) | 1,984 | 1,926 | 265 | 164.9 |
| us7000nu90 | 2024-11-26 13:47 | 6.1 | 38 km WNW of Hakui, Japan | 1,924 | 1,721 | 242 | 144.4 |
| us6000r10q | 2025-07-30 00:40 | 5.3 | 72 km SE of Vilyuchinsk, Russia (Kamchatka sequence) | 1,829 | 1,713 | 159 | 65.3 |
| ci40925991 | 2025-04-14 17:08 | 5.2 | 5 km S of Julian, CA | 1,796 | 1,701 | 130 | 175.4 |

## 7. Test cases

F = functional (automated, `pytest`), I = integration (pipeline run), Q = data quality.
Logs: [test_evidence/bluesky_features/](test_evidence/bluesky_features/README.md).

| ID | Objective | Steps | Expected result | Actual result |
|---|---|---|---|---|
| BSF-F-01 | Bot verdicts per day equal the author table built up to that day | `test_history_equals_the_author_table_of_each_day`, `test_history_turns_bots_on_at_the_right_day` | equal on 12 days; each rule switches a bot on exactly on its threshold day; posts outside the period never count | passed |
| BSF-F-02 | Place names of an earthquake | `tests/test_bsky_places.py` (5 tests) | Aomori: 青森, 岩手, 東北, 日本; Kamchatka: カムチャツカ, no prefecture; "CA": California; generic words removed; whole-word match | passed |
| BSF-F-03 | Windows count only visible posts of people | `test_before_t0_counts_visible_human_posts`, `test_first_15_minutes` | a post indexed after T0 (or T0+15) is left out; bots and unrelated posts only in `t15_posts_all`; peak minute, lift and place posts correct | passed |
| BSF-F-04 | EDA columns, concurrent earthquakes, earthquakes without posts | `test_first_hour_for_the_exploratory_analysis`, `test_concurrent_quakes_and_quakes_without_posts` | first hour counted; 10 min apart concurrent, 16 min not; no posts: 0, NULL peak minute and lift; `window_complete` false before the period | passed |
| BSF-F-05 | Bot verdict of the post's own day | `test_verdict_of_the_post_day_and_hour_buckets` | the same author is a person before midnight and a bot after it | passed |
| BSF-I-01 | The Spark job builds the table from all data | run the job (section 5) | finishes; Parquet and Hive table written | finished in 125 s; 14,956 rows |
| BSF-Q-01 | One row per earthquake, the same earthquakes as the labels | `id`s compared with `seismic.coverage_labels` in the job | 0 missing on both sides | 14,956 rows; 0 / 0 missing |
| BSF-Q-02 | Stream and batch give the same features | `test_stream_gives_the_batch_features` | equal for every earthquake; each earthquake emitted once, not before T0+15 | passed: 7 of 7 equal (8 micro-batches) |
| BSF-Q-03 | Plausible values on real data | largest `t15_posts` in the summary | the M7.6 Aomori earthquake of the demo week first | first: 4,278 human posts, lift 495 |
