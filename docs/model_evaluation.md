# Evaluation of the media-coverage models (2024–2025)

The replay week has 177 earthquakes: enough to show that the system works, too few to say how good a
model is. This evaluation runs the same two models on the whole period (14,956 earthquakes) without
leakage and scores them on the 4,504 independent labelled earthquakes of 2025 (aftershocks are left out,
as in the training data of MS2: section 2). It takes the models from
[`batch_model.py`](../src/seismic_attention/model/batch_model.py) and
[`online_model.py`](../src/seismic_attention/model/online_model.py) through the
[contract](../src/seismic_attention/model/contract.py), exactly as the replay does
([replay.md](replay.md), section 4). Whoever changes a model runs the same command and gets their numbers.

## 1. How to run it

```
python scripts/run_model_eval.py                    # everything: 2.5 min with the placeholder models
python scripts/run_model_eval.py --folds 4          # batch model retrained every 3 months (4 trainings, not 12)
python scripts/run_model_eval.py --models batch --scenarios usgs_t0_t15    # only the batch model, main case
python scripts/run_model_eval.py --quakes all       # all labelled earthquakes, aftershocks too (section 4)
python scripts/model_eval_figures.py                # the figures (host Python with matplotlib)
```

- It runs in a one-off container of the `spark-tests` service: Python 3.8, Spark with local mode, and the
  library versions of the cluster ([docker/airflow/requirements.txt](../docker/airflow/requirements.txt)).
  No running cluster is needed.
- Input: `data/processed/eval/model_table/` (1.3 MB, not in Git). One row per earthquake: the USGS
  event, the Bluesky columns of the contract, the label, the aftershock flag, and the Bluesky columns
  counted on all posts. It is written once from HDFS with `python scripts/run_model_eval.py export` (45 s;
  the stack must be running). Without HDFS, copy that folder from someone who has it. A table exported
  before 11.12.2026 has no aftershock flag: the run stops and asks for a new export. The export checks that
  its rows are the same as the rows the replay trains on (`labelled_quakes()` in
  `scripts/spark_replay_batch.py`): 14,956 rows, 0 differences.
- Output in `data/processed/eval/models/` (`--quakes all`: `models_all/`): `results.md` (all tables),
  `results.csv`, `comparisons.csv` (also per subset), `results.json`, `predictions.csv.gz` (one line per
  model and earthquake, with the magnitude, the distance class and the aftershock flag).
- The run stops if a model breaks the contract (wrong columns, `eda_t60_*` inputs, wrong output). The
  contract tests show the reason: `python scripts/run_spark_tests.py -k contract`.

## 2. Method

**Which earthquakes.** An aftershock (`aftershock` in `coverage_labels`, `labels.py`: a stronger or equal
earthquake within 250 km in the 48 h before) looks covered because the articles about the main shock name
the same place. MS2 therefore trains on the independent earthquakes of 2024–2025 with a complete GDELT
window: 9,137 of the 14,565 labelled earthquakes, 53.8% covered. The evaluation does the same by default
(`--quakes independent`): an aftershock keeps its row, so every model still predicts it, but its label is
hidden, so no model learns from it and it is not scored. In 2025 that leaves 4,504 earthquakes (57.7%
covered) and hides 3,664 aftershocks (81.8% covered). `--quakes all` keeps them and scores both groups
separately (section 4). The flag depends only on earlier earthquakes, so it is known at T0: no leakage.

**No leakage.** The label of an earthquake (`covered`: a GDELT article within 48 h, `labels.py`) is
known only 48 h after T0. A model that predicts at T0 + 15 min learns only from labels that were known
at that moment. There are three ways of training, all scored on the same earthquakes of 2025:

| Scheme | Training | Testing |
|---|---|---|
| batch, retrained | at the start of every month of 2025, on all labels known then (T0 + 48 h ≤ start) | the earthquakes of that month |
| batch, frozen | once, on the labels known on 2025-01-01 | all of 2025 (the simple 2024 → 2025 split) |
| online | test-then-train from 2024-01-01: predict at T0 + 15 min, learn the label at T0 + 48 h | its predictions for 2025 |

The retrained scheme is the replay's batch layer, only once a month instead of every night. The frozen
model shows what happens without retraining (drift). The online scheme is the replay's warm start
continued over the whole period.

**Scenarios** are the columns a model sees. The other columns are NULL; the contract allows NULL in
every column, so this works with any model that keeps the contract.

| Scenario | Columns |
|---|---|
| `usgs` | USGS only: magnitude, depth, place, time |
| `usgs_t0` | + Bluesky before T0 (`t0_base_per_min`, `t0_posts_60m`, `window_complete`) |
| `usgs_t0_t15` | + Bluesky in the first 15 minutes (`t15_*`): the replay's case |
| `all_posts` | as `usgs_t0_t15`, but the Bluesky columns are counted on all posts: bots and posts with an exclusion term too (as `t15_posts_all`). The difference to `usgs_t0_t15` is what the bot filter changes. |

**References.** Simple ones, retrained every month in the same way:
- *prior*: the share of covered earthquakes among the known labels;
- *magnitude*: a logistic regression on the magnitude alone;
- *location*: the share of covered earthquakes in the 10° × 10° cell of the epicentre (a cell with few
  labels is pulled towards the overall share);
- *logistic*: a logistic regression on that location share, the magnitude and the Bluesky inputs of the
  batch placeholder, in every scenario. For a training earthquake the location share leaves out its own
  label. It shows what a simple model that knows the location gets from Bluesky; the placeholders do not
  use the location at all;
- *logistic_full* (a check of the logistic reference, scenarios `usgs` and `usgs_t0_t15`): the same plus
  log(1 + depth), log(1 + distance to the place named by USGS) and a flag for "no named place". Posts that
  name a town could stand in for "the earthquake is near a town"; this reference already knows that.

**Metrics** of the predicted P(covered):
- ROC AUC and PR AUC (average precision);
- Brier score and log loss (are the probabilities right?);
- precision, recall and F1 of the rule "covered if P ≥ 0.5". About 58% of the independent earthquakes of
  2025 are covered, so 0.5 is a fair threshold.

95% intervals come from 1,000 bootstrap samples that draw whole days (the UTC day of T0). The
earthquakes of one day are not independent even without the aftershocks: one news story covers several of
them. Differences between two models use the same draws (paired). The results are also given in subsets,
fixed before the first run with the flag (decision 83 of the team notes): magnitude (M4.5–4.9, M5.0–5.9,
M6.0+), distance between the epicentre and the place named in the USGS text (≤ 100 km, > 100 km, no
named place: only a region or a sea; an earthquake that USGS names after the place, as "2025 Aomori
Prefecture, Japan Earthquake", counts as ≤ 100 km), and month. The paired differences are computed in
these subsets too. They are exploratory: 138 paired differences in the subsets, no correction for their
number.

## 3. Results with the placeholder models (2026-12-11, independent earthquakes)

`python scripts/run_model_eval.py`: 12 trainings of each batch series, 1,000 bootstrap samples, 2.3 min.
Scored: the 4,504 independent labelled earthquakes of 2025, 2,598 of them covered (57.7%). All tables,
also PR AUC, Brier, log loss, precision and recall: [results.md](test_evidence/models/results.md).

**ROC AUC on 2025 [95% interval]**

| Inputs (scenario) | batch placeholder, retrained monthly | online placeholder, test-then-train | logistic reference (knows the location) | logistic_full (+ depth, distance) |
|---|---|---|---|---|
| USGS only | 0.547 [0.531, 0.563] | 0.530 [0.513, 0.545] | 0.856 [0.844, 0.868] | 0.903 [0.893, 0.911] |
| + Bluesky before T0 | 0.547 [0.531, 0.563] | 0.521 [0.505, 0.536] | 0.856 [0.844, 0.867] | |
| + Bluesky at T0 + 15 (main case) | 0.587 [0.572, 0.602] | 0.556 [0.538, 0.572] | 0.861 [0.849, 0.872] | 0.903 [0.894, 0.912] |
| same, posts counted without the bot filter | 0.758 [0.743, 0.773] | 0.742 [0.727, 0.758] | 0.867 [0.856, 0.878] | |

The other references: prior 0.502, magnitude alone 0.547, location alone 0.848.

**Differences (paired bootstrap of days)**

| Question | a − b | ROC AUC [95% interval] |
|---|---|---|
| Does Bluesky help the placeholder? | batch: main case − USGS only | +0.040 [0.029, 0.052] |
| | online: main case − USGS only | +0.026 [0.009, 0.043] |
| Does Bluesky help a model that knows the location? | logistic: main case − USGS only | +0.005 [0.002, 0.007] |
| ... and one that also knows depth and distance? | logistic_full: main case − USGS only | +0.001 [−0.001, 0.002] |
| What do the first 15 minutes add? | logistic: main case − before T0 | +0.005 [0.003, 0.008] |
| What do depth and distance add? | logistic_full − logistic, USGS only | +0.047 [0.040, 0.054] |
| What does the bot filter change? | batch: main case − without the filter | −0.171 [−0.190, −0.151] |
| | logistic: main case − without the filter | −0.006 [−0.011, −0.002] |
| Retrain every month or train once? | batch: retrained − frozen | −0.008 [−0.013, −0.002] |
| Online or batch? | online − batch, main case | −0.031 [−0.048, −0.013] |
| How far is the placeholder from the reference? | batch − logistic, main case | −0.274 [−0.291, −0.258] |

**Where Bluesky helps: the gain in the subsets** (main case − USGS only, ROC AUC [95% interval])

| Subset (independent, 2025) | n | covered | logistic | logistic_full | batch placeholder |
|---|---|---|---|---|---|
| all | 4,504 | 58% | +0.005 [0.002, 0.007] | +0.001 [−0.001, 0.002] | +0.040 [0.029, 0.052] |
| M4.5–4.9 | 3,193 | 56% | +0.006 [0.003, 0.009] | +0.002 [−0.000, 0.004] | +0.041 [0.023, 0.059] |
| M5.0–5.9 | 1,198 | 61% | −0.000 [−0.004, 0.004] | −0.003 [−0.006, −0.000] | +0.054 [0.026, 0.082] |
| M6.0+ | 113 | 75% | +0.048 [0.014, 0.087] | +0.014 [−0.000, 0.034] | +0.201 [0.104, 0.302] |
| named place ≤ 100 km | 2,000 | 88% | +0.017 [0.009, 0.024] | +0.008 [0.001, 0.016] | +0.021 [−0.006, 0.048] |
| named place > 100 km | 1,214 | 61% | +0.002 [−0.005, 0.009] | +0.000 [−0.007, 0.008] | −0.003 [−0.024, 0.019] |
| no named place (region, sea) | 1,290 | 8% | +0.005 [−0.003, 0.015] | +0.005 [−0.005, 0.017] | +0.037 [−0.005, 0.083] |

What we read from it:
1. **On independent earthquakes, Bluesky adds little to what USGS already tells.** A model that knows
   the location gains +0.005 ROC AUC from the posts of the first 15 minutes; one that also knows the depth
   and the distance to the named place gains +0.001, and its interval includes 0. The placeholders gain
   more (+0.040 and +0.026) only because they know nothing but the magnitude.
2. **Where it helps, it helps strong earthquakes and earthquakes near a town.** M6.0+: +0.048 with the
   location reference (only 113 earthquakes, interval 0.014–0.087; +0.014 with logistic_full). Named place
   within 100 km: +0.017 (+0.008 with logistic_full). Elsewhere the gain is about 0. The subsets are
   exploratory (section 2).
3. **What USGS tells matters most.** The location alone gives 0.848, the logistic reference 0.856 without
   any post, and depth and distance add +0.047 more (0.903). Each column by itself (no model): latitude
   0.713, distance to the named place 0.696 (NULL = 0, so mostly "is there a named place"), depth 0.579,
   magnitude 0.548, posts of people within 15 min 0.537. The placeholders do not use the location, so the
   reference beats them by 0.27. The real models should use it.
4. **All posts predict better than the posts of people, through the place names.** Without the filter the
   placeholders look much better (0.758 instead of 0.587), and even the location reference gains a little
   (+0.006 [0.002, 0.011]). Posts with the place name within 15 min: 66% of the earthquakes with all posts,
   10% with the posts of people; as a column by itself 0.751 against 0.564. These are mostly alert
   accounts that the filter marks as bots, which probably repeat the USGS place text (not checked post by
   post). So the bot posts tell a model where the earthquake was, which USGS already says; the filtered
   columns keep their meaning: the reaction of people. With the aftershocks (section 4) the location
   reference showed no difference (+0.005 [−0.004, 0.015]).
5. **Drift is in the level, not in the relation.** The covered share of the independent earthquakes grows
   from 0.35 (January 2024) to 0.55–0.60 in every month of 2025; the median Bluesky baseline before T0
   jumps from 0.22 to 0.54 posts of people per minute between October and November 2024. Training once on
   2024 ranks slightly better than retraining every month (frozen +0.008 [0.002, 0.013]), but retraining
   gives better probabilities: Brier −0.0019 [−0.0028, −0.0011]; at P ≥ 0.5 the frozen model flags too
   few earthquakes (recall 0.38 instead of 0.60). The monthly ROC AUC of the logistic reference stays
   between 0.80 (September) and 0.89 (December).
6. **Online is a little worse than batch** with these placeholders (−0.031); in June 2025 it falls to
   0.44 on 126 earthquakes (the month of the GDELT gap, point 8).
7. **By magnitude** (main case): placeholders 0.58 / 0.54 / 0.79 (batch) for M4.5–4.9 / M5.0–5.9 / M6.0+;
   the logistic reference 0.85 / 0.88 / 0.91.
8. **June 2025** has labels for only 126 of its independent earthquakes: GDELT has no files from 14 June
   18:00 to 2 July 02:00 UTC (404 on the GDELT server, also in GDELT 1.0), so the 391 earthquakes with T0
   between 13 June and 1 July 2025 have no label (`labels.py`: at least 173 of 192 files) and are not scored.

Checks that the evaluation itself is right:
- `--quakes all` gives the numbers of the first run of 2026-12-11 (before the flag): 4,800 values, largest
  difference 3e-14 (e.g. logistic main case 0.874, USGS only 0.832).
- In the USGS-only scenario the Spark ML placeholder sees only the magnitude and gives exactly the
  magnitude reference (0.547 both): two separate implementations of the same regression agree.
- The online model predicts all 14,956 earthquakes and learns the 9,137 labels of independent earthquakes.
- The export counts the Bluesky columns on all posts again; its 15-minute counts equal the existing column
  `t15_posts_all` (763,810 posts in all windows; posts of people: 467,865).
- The first training (2025-01-01) has 4,612 labels, not all 4,633 independent ones of 2024: the label of
  an earthquake of 30 or 31 December 2024 is known only in 2025.
- The model table has the same 14,956 rows as the replay's training data (0 differences).
- Tests on made-up earthquakes of the contract (`tests/test_model_evaluation*.py`, Python 3.12 and 3.8):
  metrics equal scikit-learn's, no model sees a label that was not known yet, an aftershock is predicted
  but never learnt from or scored, the logistic regression equals scikit-learn's to 0.0001.

`python scripts/model_eval_figures.py` draws five figures for the report from `results.json` (and
`models_all/results.json`): ROC AUC per scenario, per month (with the drift of the inputs), per magnitude
class, the gain from Bluesky in the subsets, and the aftershocks.

## 4. Why the aftershocks are left out (`--quakes all`)

The first run of 2026-12-11 trained and scored on all labelled earthquakes. Scored again in the two groups
(models trained on all, 8,168 earthquakes of 2025):

| ROC AUC [95% interval] | all (8,168; 68% covered) | independent (4,504; 58%) | aftershocks (3,664; 82%) |
|---|---|---|---|
| logistic, USGS only | 0.832 [0.807, 0.855] | 0.850 [0.838, 0.861] | 0.819 [0.780, 0.862] |
| logistic, main case | 0.874 [0.857, 0.892] | 0.855 [0.844, 0.867] | 0.883 [0.852, 0.911] |
| difference (Bluesky) | +0.042 [0.015, 0.077] | +0.006 [0.003, 0.008] | +0.064 [0.017, 0.113] |
| batch placeholder, main case | 0.651 [0.607, 0.700] | 0.574 [0.560, 0.589] | 0.721 [0.647, 0.782] |

The gain from Bluesky of the first run came almost only from the aftershocks. After a large earthquake
the articles about the main shock name the same place, so its aftershocks look covered, and the
sequence gets many posts, probably many of them about the main shock (not checked post by post). So
"many posts" predicts the label of an aftershock well but says little about the aftershock itself.
Without the aftershocks (section 3) the gain is +0.005.

## 5. For Anna and Norbert

Change only your file (`batch_model.py` or `online_model.py`), run the contract tests
(`python scripts/run_spark_tests.py -k contract`), then `python scripts/run_model_eval.py`
(`--models batch,baselines` or `--models online,baselines` runs only yours and the references).
`results.md` shows your model next to the references. The one to beat is the logistic reference in the
main case on the independent earthquakes: ROC AUC 0.861 [0.849, 0.872]. A stronger and still simple one,
logistic_full, reaches 0.903 [0.894, 0.912] with or without Bluesky: a model that does not reach it does
not use what USGS tells. A slow model can use `--folds 4` (4 trainings instead of 12). The model table is
the same for everyone, so the numbers can be compared. Use `--quakes all` only to compare with the old
numbers: the replay's models learn only from independent earthquakes too.
