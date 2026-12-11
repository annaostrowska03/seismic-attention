# Bluesky topic filter (embeddings)

The search keywords also return posts that use them with another meaning: the video game Quake, the
Pokémon move "Earthquake", "a political earthquake", "a tsunami of emails", the album "Tsunami Sea".
The exclusion terms of the pre-processing ([bluesky.md](bluesky.md), section 5) catch only some of
them, and only in English. This filter compares every post with prototype sentences, in any language.

Status: MS3 computes the scores offline for all posts and chooses the threshold on the labels. Use in
the stream is planned for MS4.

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

- **Data:** the labelled sample (`scripts/make_label_sample.py`, 400 posts, halves A and B), using the
  `topic` label (event / general / other / unsure).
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

After the labelling (the column `topic` in `data/processed/labels/bsky_label_sample.csv`):

```
python scripts/eval_topic_filter.py
```

It prints the report and writes `data/processed/eval/topic_filter_eval.txt` and `.json` (the
threshold to use is under `final`). It refuses to run while some posts have no topic label
(`--allow-partial` gives preliminary numbers). With fewer than 40 posts labelled other it asks for the
top-up: `python scripts/make_label_sample.py --top-up` writes `bsky_label_sample_topup.csv` (label
its `topic` column) and its key next to the first sample, and the next run reads both. A dry run on
made-up labels: [test_evidence/topic_filter/](test_evidence/topic_filter/README.md).
