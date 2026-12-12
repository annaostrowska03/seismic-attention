# Bluesky bot filter

A rule-based filter that marks posts from automated and institutional accounts (earthquake alert
bots, news feeds, advertising bots). Without them, the attention features count the reaction of
people. Code: `src/seismic_attention/bot_filter/rules.py` (rules in Spark) and
`scripts/spark_bot_filter.py` (batch job).

Version 1. The rules were set on 2026-12-10, before any post was labelled. They come from the most
active accounts of 2024–2025.

## 1. Rules (v1)

The rules apply to authors, not to single posts. The batch layer computes them from all posts of
an author in the study period, optionally only before a cut-off time, and writes an author table.
A post gets `is_bot = true` when its author matches at least one rule.

| Rule | The author is a bot when | Typical accounts |
|---|---|---|
| `volume` | ≥ 5 posts per active day (a day with at least one post) and ≥ 30 active days | alert bots, trending-words bots, news mirrors |
| `template` | ≥ 20 posts with ≥ 30 normalised characters, and at least half of them start with the same 20 normalised characters as another post of the author | alert bots (place and numbers change, the beginning does not), advertising and news-feed bots |
| `empty_feed` | ≥ 20 posts, and at least 80% of them have empty text | accounts that post only link cards or images |

**Normalised text:** lower case; links → `u`; @mentions → `@`; every run of digits → `0`; runs of
whitespace → one space; trimmed. The `template` rule compares the beginnings of posts. A first
attempt compared "word shapes" (every run of letters → `a`), but Japanese has no spaces, so short
posts by people looked like a template.

**Not used:**
- the share of replies, because some alert bots reply to their own posts (up to 82% of their posts);
- likes;
- the account creation date, which is not reliable ([bluesky.md](bluesky.md), section 9).

## 2. Posts with empty text

1.8% of the posts (24,489) have no text, only an image or a link card. The search matched them on
text that we do not store. 15,316 of them (63%) come from 195 accounts with at least 20 posts, at
least 80% of them empty. 99% of these posts have no language tag and they get almost no likes, so
the `empty_feed` rule removes them. For all other empty posts, the author decides.

Every post also gets `has_text`. A post with `has_text = false` counts in the number of posts, but
features computed from the text (place names, language) skip it.

## 3. Batch view and speed layer

The author table is a batch view. The speed layer does not compute the rules again: it looks up
the author of each post in the latest table. This is the handoff from the batch layer to the speed
layer. With `--until`, the table is built only from posts before a given time, so a replay uses
only what was known at the simulated time. Authors who are not in the table count as people.

## 4. Evaluation protocol

Fixed on 2026-12-10, before labelling.

- **Data:** the 400 posts from `scripts/make_label_sample.py`, in 8 cells (author activity ×
  keyword group) of 50 posts each, seed 20261210. The team gives the `author` label (human / org /
  bot / unsure) by hand, without seeing the filter's verdict.
- **Positive class:** `author` = bot or org, because neither of them is the reaction of people.
  Negative class: human. Posts labelled `unsure` are left out of precision and recall. Their
  number is reported, and the metrics are also given with all of them counted as positive and all
  counted as negative.
- **Prediction:** `is_bot` from the author table built on all posts of the study period (no
  `--until`). The batch features use the same table.
  *(Changed on 2026-12-11, after this protocol was fixed: the features now take the verdict of the
  post's day, i.e. the author table built only from earlier days, so a model cannot know which
  accounts turn out to be bots later; see [bluesky_features.md](bluesky_features.md), section 2,
  "Human post". This evaluation still uses the table of the whole period, as fixed above.)*
- **Metrics:**
  - precision, recall and F1, weighted with the cell weights from `bsky_label_key.csv` (posts in
    the cell / posts drawn), so they estimate the values for all posts;
  - 95% intervals from 2,000 bootstrap resamples drawn within the cells;
  - unweighted counts per cell.
- **Expected result** (for the test document): weighted precision ≥ 0.90 and weighted recall ≥ 0.80.
- **Also reported, but not used for any decision:**
  - recall for bot and for org separately;
  - the labels of the posts caught by each rule;
  - posts with `has_text = false`, separately.
- **No tuning on these labels:** the thresholds stay as they are. A rule changed after seeing the
  labels is reported as a new version, and its results are marked as measured on the same sample
  that was used to change it.
- **Halves A/B** of the sample are kept for the threshold of the semantic (embedding) filter. The
  threshold is chosen on one half and checked on the other, and then the other way round.

### Results (BOT-E-01, 2026-12-12)

The team labelled the 400 posts on 2026-12-12 in a text file (`annotation.txt`), imported into the
sample with `scripts/import_label_answers.py`. Posts neither in English nor in Polish were shown with a
Polish translation made by an AI assistant that saw neither the key file nor the filter's verdicts. A
second AI chat helped to tidy the file and commented on it, but wrote and changed no answer. Nobody
opened `bsky_label_key.csv` while labelling. Labels: human 186, org 25, bot 181, unsure 8. The protocol
and the rules were not changed after the labels were seen. Log:
[test_evidence/bot_filter/03_eval_bot_filter.txt](test_evidence/bot_filter/03_eval_bot_filter.txt).

| Weighted, bot or org = positive (392 posts, unsure left out) | Value [95% interval] |
|---|---|
| precision | 0.973 [0.938, 0.997] |
| recall | 0.821 [0.769, 0.871] |
| F1 | 0.891 [0.855, 0.922] |

- **The expected result is met:** precision ≥ 0.90 and recall ≥ 0.80. The recall interval reaches
  below 0.80, so the estimate meets the threshold but does not exclude a lower value.
- **Unsure (8 posts):** counted as positive, recall 0.812; counted as negative, precision 0.955. The
  result holds both ways.
- **Unweighted:** tp 144, fp 8, fn 62, tn 178 (recall 0.70). The sample over-represents small
  accounts; the rules catch 95 of the 97 bot or org posts of accounts with 1,000+ posts and none of
  the 6 of accounts with fewer than 10 posts, and the large accounts carry most posts.
- **Reported only:** recall for bots 0.870 [0.822, 0.906], for organisations 0.118 [0.060, 0.211]
  (5 of 25 org posts caught). An organisation that writes every post itself, without a template and
  with fewer than 5 posts a day, looks like a person to the rules. 54 of the 62 missed posts come from
  accounts with 10 to 999 posts.
- **Caught by each rule (unweighted):** `volume` 92 bot, 1 human, 1 unsure; `template` 131 bot, 5 org,
  7 human, 1 unsure; `empty_feed` 6 bot. 8 posts of people are flagged (7 by `template`).
- **Posts without text:** 10 (bot 8, unsure 2); 6 of the bots and 1 unsure flagged.

## 5. Known limitations

- **News feeds with a new headline in every post** and fewer than 5 posts per active day are not
  caught, e.g. Japanese headline feeds. 8 of the 115 accounts with more than 1,000 posts are missed.
- **Short repeated texts are not used**, because people post "地震" after every tremor. Because of
  this, an account that posted the same 6-character text 1,236 times is not caught.
- **New accounts:** a new bot is caught only after it has 20 posts (`template`, `empty_feed`) or
  30 active days (`volume`) in the batch view. In the replay week 2025-12-05..12, 16.2% of the
  posts (7,452) come from accounts not seen before. Even with the whole period, the rules mark only
  71 of these posts as bot posts. Rebuilding the table every simulated day instead of once before
  the week raises the share of removed posts in that week from 35.4% to 36.6%; the whole period
  gives 37.0%.
- **`template` can mark a person** who starts every post with the same block of hashtags.
- **Organisations are not separated from bots:** both count as positives, but the rules catch an
  organisation only when it posts like a bot (BOT-E-01: 5 of 25 org posts, weighted recall 0.118).

## 6. How to run

```bash
# author table from all posts of the period -> hdfs:///curated/bsky/authors,
# control numbers -> data/processed/bot_filter_summary.json
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bot_filter.py

# the table as it was known before a time (replay) -> hdfs:///curated/bsky/authors_until/until=2025-12-05
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bot_filter.py --until 2025-12-05

# local copy for the evaluation on the labels (data/processed is not in Git)
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/spark_bot_filter.py \
    --output file:///opt/app/data/processed/bsky/authors \
    --summary-file /opt/app/data/processed/bot_filter_summary_local.json

# tests (Spark tests need Java; this runs them in the Spark container)
python scripts/run_spark_tests.py -k bot_filter

# evaluation on the labelled sample (BOT-E-01; host Python with pyarrow, needs the local copy above)
# -> data/processed/eval/bot_filter_eval.json and .txt
python scripts/eval_bot_filter.py
```

In Git Bash, prefix the `docker compose exec` commands with `MSYS_NO_PATHCONV=1`.

## 7. Control numbers (2024–2025)

Source: `data/processed/bot_filter_summary.json` from the Spark job on HDFS (2026-12-10, 76 s).

| Number | Authors | Posts |
|---|---|---|
| all, study period | 223,461 | 1,370,530 |
| bots (at least one rule) | 753 (0.34%) | 711,017 (51.9%) |
| … `volume` | 104 | 610,999 |
| … `template` | 542 | 675,329 |
| … `empty_feed` | 195 | 15,389 |
| posts with empty text / of them from bots | – | 24,489 / 15,679 (64.0%) |

A post can match several rules, so the rows per rule add up to more than the bots.

## 8. Test cases

F = functional (automated, `pytest`), I = integration (pipeline run), Q = data quality,
E = evaluation on hand-labelled data. Logs: [test_evidence/bot_filter/](test_evidence/bot_filter/README.md).

| ID | Objective | Steps | Expected result | Actual result |
|---|---|---|---|---|
| BOT-F-01 | Text is normalised in the same way for every language | `test_normalized_text` | links (also shortened ones), @mentions, digits (also full-width) and Unicode spaces replaced; "e.g." or "km/h" are not links | passed |
| BOT-F-02 | `volume` at its thresholds | `test_volume_rule_boundaries` | 30 days × 5 posts: bot; 29 days, or 149 posts in 30 days: not | passed |
| BOT-F-03 | `template` at its thresholds; short posts do not count | `test_template_rule_boundaries`, `test_template_ignores_short_posts` | 10 of 20 long posts repeated: bot; 9 of 20, or only 19 long posts: not; 80 short identical posts: not | passed |
| BOT-F-04 | `empty_feed` at its thresholds | `test_empty_feed_rule_boundaries` | 16 of 20 empty (empty, whitespace or missing text): bot; 15 of 20, or only 19 posts: not | passed |
| BOT-F-05 | Posts get the verdict of their author and `has_text` | `test_label_posts`, `test_several_rules_are_listed` | unknown author counts as a person; a post with only a link has text; all matching rules listed | passed |
| BOT-F-06 | Only posts of the period before the cut-off are used | `test_author_table_uses_only_period_posts_before_until`, `test_parse_until`, `test_output_folder_name_of_a_cut_off` | a post exactly at the cut-off is left out; a wrong date is rejected; folder name without ":" | passed |
| BOT-F-07 | Control numbers of the table | `test_summarize` | counts in total and per rule correct | passed |
| BOT-F-08 | The evaluation computes what section 4 fixes | `tests/test_evaluation.py` | weighted precision, recall and F1 and bootstrap intervals within cells correct on hand-made rows; unsure left out, or counted both ways; label file read when saved by Excel (UTF-8 or Windows-1250, `;` or `,`); wrong values reported | passed |
| BOT-F-09 | Labels typed in a text file reach the label file, and nothing else changes | `tests/test_import_label_answers.py` | codes such as `h,e` become the label words (human, event, ...) in author, topic and note; every other byte of the CSV stays the same and a copy is saved first; a missing or wrong answer, swapped codes (`e,h`), a repeated, missing or unknown post number or a wrong order: listed with the post number, nothing written; `--check` writes nothing | passed |
| BOT-I-01 | The Spark job builds the table from all posts in HDFS | run the job (section 6) | finishes; table and summary written | finished in 76 s; 223,461 authors |
| BOT-Q-01 | The table covers every post of the period once | `posts` in the summary vs `in_period` in `bsky_summary.json` | equal | 1,370,530 = 1,370,530 |
| BOT-E-01 | The filter on the labelled sample | protocol in section 4; `python scripts/eval_bot_filter.py` | weighted precision ≥ 0.90 and weighted recall ≥ 0.80 | passed (2026-12-12): precision 0.973 [0.938, 0.997], recall 0.821 [0.769, 0.871]; section 4, Results |
