# Media-coverage models – test evidence

Evaluation of the models on 2024–2025 ([docs/model_evaluation.md](../../model_evaluation.md)), here with
the placeholder models of 2026-12-11. By default the models learn from and are scored on the independent
earthquakes (aftershocks left out, as in MS2). Each log starts with the test cases it covers, the command,
the run time, what was expected, what came out and the exit code.

| File | Test cases |
|---|---|
| `01_model_table_export.txt` | MOD-I-01: the model table from HDFS with the aftershock flag; its rows equal the rows the replay trains on (14,956, 0 differences) |
| `02_model_eval_run.txt` | MOD-I-02: the whole evaluation on the independent earthquakes (batch retrained 12 times and frozen, online, 4 scenarios, 5 references, 1,000 bootstrap samples of days); MOD-E-06: training time of the batch model |
| `results.md`, `results.csv`, `comparisons.csv` | MOD-E-01 … MOD-E-05, MOD-E-08: the tables of the run above (copied from `data/processed/eval/models/`) |
| `04_model_eval_run_all_quakes.txt`, `results_all_quakes.md`, `comparisons_all_quakes.csv` | MOD-E-07: the same on all labelled earthquakes (`--quakes all`), scored also on independent earthquakes and aftershocks; it gives the numbers of the run before the flag again |
| `03_pytest_model_evaluation.txt` | MOD-F-01 … MOD-F-05: tests of the evaluation on the made-up earthquakes of the contract, Python 3.12 (host) and 3.8 (cluster image), none skipped in the cluster image |

| ID | What is checked | Where in `results.md` |
|---|---|---|
| MOD-E-01 | What the Bluesky columns add to the USGS columns (placeholders, the logistic reference and logistic_full) | Differences: `usgs_t0_t15` − `usgs` |
| MOD-E-02 | What the bot filter changes | Differences: `usgs_t0_t15` − `all_posts` |
| MOD-E-03 | The models against the references (prior, magnitude, location, logistic, logistic_full) | All of 2025 |
| MOD-E-04 | Drift: retrained every month, trained once (frozen), online; ROC AUC per month | Differences: retrained − frozen; By month |
| MOD-E-05 | Quality per magnitude class | By magnitude |
| MOD-E-06 | Each batch training ≤ 180 s (contract) | `02_model_eval_run.txt`, column "fit s" |
| MOD-E-07 | Why the aftershocks are left out: the gain from Bluesky on all earthquakes, on independent ones and on aftershocks | `results_all_quakes.md`: Independent earthquakes and aftershocks |
| MOD-E-08 | Where Bluesky helps: the paired differences by magnitude and by distance to the place named by USGS (exploratory) | By magnitude; By distance to the place named by USGS |
| MOD-F-01 | ROC AUC, PR AUC, Brier, log loss, precision, recall, F1 equal scikit-learn's (and the replay's AUC) | `test_metrics_*` |
| MOD-F-02 | No leakage: a model learns only labels known 48 h after T0; scenarios hide the other columns | `test_scenarios_*`, `test_folds_*`, `test_training_uses_only_labels_known_*`, `test_online_*`, the Spark test |
| MOD-F-03 | The references: prior, magnitude, location share per cell, logistic regression (= scikit-learn, own label left out), logistic_full (depth and distance) | `test_prior_*`, `test_location_*`, `test_logistic_*`, `test_column_auc_*` |
| MOD-F-04 | Bootstrap of whole days (paired) and the scores by magnitude, distance, group, month and differences, also within the subsets | `test_bootstrap_*`, `test_score_*` |
| MOD-F-05 | Independent earthquakes: an aftershock is predicted but never learnt from or scored; the distance classes | `test_independent_population_*`, `test_models_learn_and_are_scored_only_on_independent_*`, `test_distance_*` |
