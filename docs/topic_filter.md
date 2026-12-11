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
