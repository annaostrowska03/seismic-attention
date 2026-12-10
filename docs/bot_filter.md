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
  keyword group) of 50 posts each, seed 20261210. The `author` label (human / org / bot / unsure)
  is given by hand, without seeing the filter's verdict.
- **Positive class:** `author` = bot or org, because neither of them is the reaction of people.
  Negative class: human. Posts labelled `unsure` are left out of precision and recall. Their
  number is reported, and the metrics are also given with all of them counted as positive and all
  counted as negative.
- **Prediction:** `is_bot` from the author table built on all posts of the study period (no
  `--until`). The batch features use the same table.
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
- **Organisations are not separated from bots:** both are removed.
