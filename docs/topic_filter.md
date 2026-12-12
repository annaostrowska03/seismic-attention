# Bluesky topic filter (embeddings)

The search keywords also return posts that use them with another meaning: the video game Quake, the
Pokémon move "Earthquake", "a political earthquake", "a tsunami of emails", the album "Tsunami Sea".
The exclusion terms of the pre-processing ([bluesky.md](bluesky.md), section 5) catch only some of
them, and only in English. This filter compares every post with prototype sentences, in any language.

Status: MS3 computes the scores offline for all posts and chose the threshold on the labels on
2026-12-12: `score_mean` < 0.00545 (section 4). The features still use only the exclusion terms; use in
the features and in the stream is planned for MS4.

## 1. Method

- **Model:** `intfloat/multilingual-e5-small`, a sentence-embedding model (an encoder, not a language
  model). It covers about 100 languages, including Japanese and Turkish, and runs on a CPU.
- **Prefix:** every text, posts and prototypes alike, gets the prefix `query: `, as the model's
  authors advise for symmetric tasks.
- **Cleaning:** links and @mentions are removed and whitespace is collapsed. Posts without text (only
  an image or a link card) get no score.
- **Prototypes:** [src/seismic_attention/topic_filter/prototypes.json](../src/seismic_attention/topic_filter/prototypes.json),
  56 positive sentences (earthquakes: felt shaking, news, warnings, aftermath, preparedness) and
  36 negative sentences (other meanings) in 9 languages: en, ja, tr, es, pt, de, fr, it, id.
- **Scores per post:** with normalised embeddings, cosine similarity to each prototype, then
  - `sim_pos_max`, `sim_pos_mean`: the highest and the mean similarity to the positive sentences;
  - `sim_neg_max`, `sim_neg_mean`: the same for the negative sentences;
  - `score_max = sim_pos_max − sim_neg_max` and `score_mean = sim_pos_mean − sim_neg_mean`.

  A low score means "probably not about earthquakes".

## 2. Evaluation protocol

Fixed on 2026-12-10, before labelling. The prototype sentences were written before labelling,
without looking at the labelled sample.

- **Data:** the sample labelled by hand by the team (`scripts/make_label_sample.py`, 400 posts, halves
  A and B), using the `topic` label (event / general / other / unsure).
- **Positive class:** `topic` = other, because the filter should remove these posts. Negative class:
  event or general. Posts labelled `unsure` are left out and counted. Posts without text are
  reported separately.
- **Rule:** a post is flagged when its score is below the threshold.
- **Choosing the threshold:**
  - On half A, for each variant (`score_max`, `score_mean`), find the threshold with the highest
    weighted F1, using the cell weights from `bsky_label_key.csv`. Keep the variant with the higher F1.
  - On half B, measure weighted precision, recall and F1, with 95% intervals from 2,000 bootstrap
    resamples within the cells.
  - Then the other way round: choose on B and measure on A. Both results are reported.
  - The threshold used later is chosen in the same way on A and B together. Its expected quality is
    the one measured on the held-out halves.
- **Too few "other" posts:** if fewer than 40 posts are labelled other, 100 more posts are labelled
  before choosing (keyword group "quake/tsunami without earthquake", accounts with fewer than 100
  posts).
- **No changes after the labels:** the prototype sentences are not changed after seeing the labels.
  A changed set is a new version and is reported as such.

*Clarifications (2026-12-11, written with the script, before any label was read; the rules above are
unchanged):*

- *Candidate thresholds are the midpoints between neighbouring distinct scores of the half, plus one
  just above the highest score. On equal F1 the lower threshold wins (it removes fewer posts); on equal
  F1 of the two variants, `score_max` is kept.*
- *Posts labelled `unsure` and posts without text (no score) take no part in choosing or measuring;
  the report counts them.*
- *"Fewer than 40 posts labelled other" counts the posts labelled other that have a score. The 100
  extra posts are 50 from each of the cells `<10 | quake_tsunami` and `10-99 | quake_tsunami`, none
  drawn before, split into halves A and B at random. The weight of these two cells becomes posts in
  the cell / all posts drawn from it. After the top-up the threshold is chosen even if there are still
  fewer than 40.*
- *"Expected quality" is the mean of the two held-out results (A → B and B → A). The result of the
  final threshold on all labelled posts is shown too, marked as optimistic (in-sample).*
- *Reported for comparison only, without any decision: the exclusion terms (`unrelated_candidate`)
  on the same posts, and how many posts of the period the final threshold flags.*

## 3. How to run the evaluation (test TOP-E-01)

After the team has labelled the sample (the column `topic` in `data/processed/labels/bsky_label_sample.csv`):

```
python scripts/eval_topic_filter.py
```

It prints the report and writes `data/processed/eval/topic_filter_eval.txt` and `.json` (the
threshold to use is under `final`). It refuses to run while some posts have no topic label
(`--allow-partial` gives preliminary numbers). With fewer than 40 posts labelled other it asks for the
top-up: `python scripts/make_label_sample.py --top-up` writes `bsky_label_sample_topup.csv` (label
its `topic` column) and its key next to the first sample, and the next run reads both. A dry run on
made-up labels: [test_evidence/topic_filter/](test_evidence/topic_filter/README.md).

## 4. Results (TOP-E-01, 2026-12-12)

The labels of the team on the same 400 posts as BOT-E-01 ([bot_filter.md](bot_filter.md), section 4,
Results): event 219, general 72, other 92, unsure 17. 92 posts labelled other have a score, so no top-up
was needed. 376 posts take part (half A 189, half B 187); left out are the 17 posts without a score
(event 7, unsure 10) and the other 7 posts labelled unsure. The prototype sentences and the protocol were
not changed after the labels were seen. Log:
[test_evidence/topic_filter/03_eval_topic_filter.txt](test_evidence/topic_filter/03_eval_topic_filter.txt).

| Chosen on | Threshold | Measured on | Precision | Recall | F1 |
|---|---|---|---|---|---|
| A (189 posts) | `score_mean` < 0.0046 | B (187 posts, 41 other) | 0.706 [0.487, 0.916] | 0.636 [0.448, 0.803] | 0.669 [0.492, 0.812] |
| B (187 posts) | `score_mean` < 0.0060 | A (189 posts, 51 other) | 0.691 [0.509, 0.865] | 0.804 [0.639, 0.937] | 0.743 [0.593, 0.865] |

Weighted with the cell weights; 95% intervals from 2,000 bootstrap resamples within the cells.

- **Threshold to use:** `score_mean` < 0.00545, chosen in the same way on A and B together (the report
  of the script rounds it to 0.0055; the exact value is under `final` in `topic_filter_eval.json`).
  `score_mean` won on A, on B and on both together (weighted F1 0.749 against 0.614 for `score_max` on
  all 376 posts).
- **Expected quality** (mean of the two held-out results): precision 0.698, recall 0.720, F1 0.706. On
  all labelled posts (in-sample, optimistic): 0.741, 0.758 and 0.749. The intervals are wide, because
  each half has only 41 or 51 posts labelled other.
- **All posts of the period:** the threshold flags 173,330 of the 1,325,165 posts with a score (13.1%).
  Posts without a score (45,365: no text left after links and @mentions are removed) are never flagged.
- **Reported only:** the exclusion terms of the pre-processing on the same 376 posts: precision 1.000,
  recall 0.116 [0.055, 0.196], F1 0.208. Every post they flag is about something else, but they find
  only about one in nine of these posts.
