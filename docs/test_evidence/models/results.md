# Media-coverage models: evaluation on 2025 (docs/model_evaluation.md)

Quakes: independent. Independent earthquakes only, as in MS2: the 5428 labelled aftershocks (a stronger or equal earthquake within 250 km in the 48 h before, coverage_labels) are predicted, but no model learns from them and they are not scored.

Earthquakes scored: 4504 (T0 in 2025, with a label), covered: 2598 (0.577). Labels known 48 h after T0. Batch model: `spark_ml` on mag, t15_posts, t15_lift, t15_posts_place, t0_posts_60m, t15_concurrent_quakes; online model inputs: concurrent, log_before, log_lift, log_place, log_posts, mag. Batch retrained 12 times (start of each test period); frozen = trained once on the labels known on 2025-01-01. References: prior = share of covered earthquakes; magnitude = logistic regression on the magnitude; location = share of covered earthquakes in the 10° cell of the epicentre; logistic = logistic regression on that location share, the magnitude and the Bluesky inputs of the batch placeholder (per scenario); logistic_full = logistic + log depth, log distance to the place named by USGS and no named place (scenarios usgs and usgs_t0_t15). 95% intervals: 1000 bootstrap samples of whole days (seed 20261212). Python 3.8.10, Spark 3.5.3.

## All of 2025

| model | scheme | scenario | ROC AUC [95% CI] | PR AUC [95% CI] | Brier [95% CI] | log loss | precision / recall / F1 at P >= 0.5 | fit s (mean / max) |
|---|---|---|---|---|---|---|---|---|
| prior | retrained | - | 0.502 [0.485, 0.519] | 0.577 [0.556, 0.598] | 0.247 [0.247, 0.248] | 0.688 | 0.574 / 0.900 / 0.701 | 0.0 / 0.0 |
| magnitude | retrained | - | 0.547 [0.531, 0.563] | 0.621 [0.601, 0.642] | 0.245 [0.244, 0.247] | 0.684 | 0.608 / 0.643 / 0.625 | 0.0 / 0.0 |
| magnitude | frozen | - | 0.548 [0.532, 0.563] | 0.617 [0.599, 0.637] | 0.248 [0.246, 0.249] | 0.688 | 0.619 / 0.421 / 0.501 | 0.0 / 0.0 |
| location | retrained | - | 0.848 [0.835, 0.859] | 0.863 [0.850, 0.876] | 0.158 [0.154, 0.163] | 0.485 | 0.775 / 0.866 / 0.818 | 0.0 / 0.0 |
| batch | retrained | usgs | 0.547 [0.531, 0.563] | 0.621 [0.601, 0.642] | 0.245 [0.244, 0.247] | 0.684 | 0.608 / 0.643 / 0.625 | 1.0 / 5.3 |
| batch | frozen | usgs | 0.548 [0.532, 0.563] | 0.617 [0.599, 0.637] | 0.248 [0.246, 0.249] | 0.688 | 0.619 / 0.421 / 0.501 | 0.5 / 0.5 |
| online | test-then-train | usgs | 0.530 [0.513, 0.545] | 0.608 [0.588, 0.629] | 0.244 [0.241, 0.247] | 0.681 | 0.579 / 0.978 / 0.728 | - |
| logistic | retrained | usgs | 0.856 [0.844, 0.868] | 0.876 [0.864, 0.889] | 0.153 [0.147, 0.159] | 0.464 | 0.806 / 0.801 / 0.804 | 0.0 / 0.1 |
| logistic_full | retrained | usgs | 0.903 [0.893, 0.911] | 0.920 [0.911, 0.928] | 0.124 [0.119, 0.130] | 0.392 | 0.838 / 0.860 / 0.849 | 0.0 / 0.1 |
| batch | retrained | usgs_t0 | 0.547 [0.531, 0.563] | 0.617 [0.598, 0.638] | 0.244 [0.242, 0.246] | 0.681 | 0.593 / 0.810 / 0.685 | 0.5 / 0.6 |
| batch | frozen | usgs_t0 | 0.549 [0.533, 0.564] | 0.621 [0.601, 0.641] | 0.246 [0.244, 0.247] | 0.684 | 0.612 / 0.589 / 0.600 | 0.4 / 0.4 |
| online | test-then-train | usgs_t0 | 0.521 [0.505, 0.536] | 0.602 [0.581, 0.625] | 0.245 [0.242, 0.248] | 0.683 | 0.579 / 0.951 / 0.720 | - |
| logistic | retrained | usgs_t0 | 0.856 [0.844, 0.867] | 0.876 [0.864, 0.888] | 0.151 [0.145, 0.157] | 0.460 | 0.793 / 0.830 / 0.811 | 0.0 / 0.1 |
| batch | retrained | usgs_t0_t15 | 0.587 [0.572, 0.602] | 0.689 [0.670, 0.706] | 0.235 [0.232, 0.237] | 0.658 | 0.627 / 0.596 / 0.611 | 0.7 / 0.7 |
| batch | frozen | usgs_t0_t15 | 0.594 [0.579, 0.610] | 0.694 [0.676, 0.712] | 0.237 [0.234, 0.239] | 0.662 | 0.664 / 0.375 / 0.479 | 0.6 / 0.6 |
| online | test-then-train | usgs_t0_t15 | 0.556 [0.538, 0.572] | 0.671 [0.651, 0.690] | 0.239 [0.236, 0.243] | 0.668 | 0.581 / 0.807 / 0.676 | - |
| logistic | retrained | usgs_t0_t15 | 0.861 [0.849, 0.872] | 0.883 [0.870, 0.895] | 0.149 [0.143, 0.155] | 0.453 | 0.800 / 0.822 / 0.811 | 0.0 / 0.2 |
| logistic_full | retrained | usgs_t0_t15 | 0.903 [0.894, 0.912] | 0.921 [0.912, 0.930] | 0.122 [0.117, 0.128] | 0.385 | 0.826 / 0.883 / 0.853 | 0.0 / 0.1 |
| batch | retrained | all_posts | 0.758 [0.743, 0.773] | 0.807 [0.792, 0.823] | 0.197 [0.191, 0.202] | 0.577 | 0.725 / 0.801 / 0.761 | 0.6 / 0.8 |
| batch | frozen | all_posts | 0.758 [0.743, 0.773] | 0.806 [0.792, 0.822] | 0.200 [0.194, 0.206] | 0.586 | 0.719 / 0.821 / 0.767 | 0.6 / 0.6 |
| online | test-then-train | all_posts | 0.742 [0.727, 0.758] | 0.789 [0.771, 0.805] | 0.201 [0.195, 0.207] | 0.588 | 0.734 / 0.776 / 0.754 | - |
| logistic | retrained | all_posts | 0.867 [0.856, 0.878] | 0.889 [0.877, 0.900] | 0.143 [0.137, 0.149] | 0.440 | 0.790 / 0.864 / 0.826 | 0.0 / 0.1 |

## Differences (a minus b, paired bootstrap of days)

| a | b | ROC AUC [95% CI] | PR AUC [95% CI] | Brier [95% CI] |
|---|---|---|---|---|
| batch:retrained:usgs_t0 | batch:retrained:usgs | +0.000 [-0.008, 0.009] | -0.004 [-0.009, 0.001] | -0.001 [-0.002, -0.001] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs_t0 | +0.040 [0.029, 0.051] | +0.071 [0.059, 0.083] | -0.009 [-0.011, -0.007] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs | +0.040 [0.029, 0.052] | +0.068 [0.055, 0.079] | -0.010 [-0.012, -0.008] |
| batch:retrained:usgs_t0_t15 | batch:retrained:all_posts | -0.171 [-0.190, -0.151] | -0.118 [-0.134, -0.102] | +0.038 [0.033, 0.044] |
| online:test-then-train:usgs_t0 | online:test-then-train:usgs | -0.009 [-0.016, -0.002] | -0.007 [-0.011, -0.002] | +0.001 [0.001, 0.002] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs_t0 | +0.035 [0.019, 0.051] | +0.069 [0.053, 0.083] | -0.006 [-0.009, -0.003] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs | +0.026 [0.009, 0.043] | +0.063 [0.046, 0.077] | -0.005 [-0.008, -0.002] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:all_posts | -0.186 [-0.205, -0.169] | -0.118 [-0.135, -0.102] | +0.039 [0.033, 0.044] |
| logistic:retrained:usgs_t0 | logistic:retrained:usgs | -0.000 [-0.002, 0.001] | -0.000 [-0.002, 0.001] | -0.002 [-0.002, -0.001] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0 | +0.005 [0.003, 0.007] | +0.007 [0.003, 0.010] | -0.002 [-0.003, -0.001] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs | +0.005 [0.002, 0.007] | +0.006 [0.002, 0.009] | -0.004 [-0.005, -0.003] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:all_posts | -0.006 [-0.011, -0.002] | -0.006 [-0.010, -0.002] | +0.006 [0.003, 0.008] |
| batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | -0.008 [-0.013, -0.002] | -0.005 [-0.008, -0.002] | -0.002 [-0.003, -0.001] |
| online:test-then-train:usgs_t0_t15 | batch:retrained:usgs_t0_t15 | -0.031 [-0.048, -0.013] | -0.018 [-0.029, -0.007] | +0.004 [0.002, 0.007] |
| batch:retrained:usgs_t0_t15 | magnitude:retrained | +0.040 [0.029, 0.052] | +0.068 [0.055, 0.079] | -0.010 [-0.012, -0.008] |
| online:test-then-train:usgs_t0_t15 | magnitude:retrained | +0.009 [-0.012, 0.029] | +0.050 [0.032, 0.065] | -0.006 [-0.009, -0.003] |
| batch:retrained:usgs_t0_t15 | location:retrained | -0.261 [-0.280, -0.242] | -0.175 [-0.192, -0.156] | +0.077 [0.072, 0.082] |
| online:test-then-train:usgs_t0_t15 | location:retrained | -0.292 [-0.312, -0.273] | -0.192 [-0.211, -0.174] | +0.081 [0.076, 0.086] |
| batch:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.274 [-0.290, -0.258] | -0.194 [-0.209, -0.179] | +0.086 [0.081, 0.092] |
| online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.305 [-0.324, -0.288] | -0.212 [-0.228, -0.194] | +0.091 [0.085, 0.096] |
| logistic:retrained:usgs | location:retrained | +0.008 [0.005, 0.012] | +0.013 [0.008, 0.018] | -0.005 [-0.007, -0.003] |
| logistic_full:retrained:usgs_t0_t15 | logistic_full:retrained:usgs | +0.001 [-0.001, 0.002] | +0.001 [-0.000, 0.003] | -0.002 [-0.003, -0.001] |
| logistic_full:retrained:usgs | logistic:retrained:usgs | +0.046 [0.040, 0.053] | +0.043 [0.036, 0.051] | -0.028 [-0.032, -0.025] |

## By magnitude (scenario usgs_t0_t15 and references): ROC AUC [95% CI], PR AUC

| series | M4.5-4.9 (n, covered) | M5.0-5.9 (n, covered) | M6.0+ (n, covered) |
|---|---|---|---|
| prior:retrained | 0.507 [0.486, 0.527], PR 0.562 (3193, 1785) | 0.480 [0.447, 0.514], PR 0.594 (1198, 728) | 0.617 [0.511, 0.721], PR 0.842 (113, 85) |
| magnitude:retrained | 0.539 [0.520, 0.558], PR 0.595 (3193, 1785) | 0.491 [0.458, 0.520], PR 0.620 (1198, 728) | 0.589 [0.487, 0.696], PR 0.822 (113, 85) |
| magnitude:frozen | 0.539 [0.521, 0.557], PR 0.586 (3193, 1785) | 0.503 [0.472, 0.532], PR 0.622 (1198, 728) | 0.561 [0.465, 0.665], PR 0.806 (113, 85) |
| location:retrained | 0.841 [0.827, 0.854], PR 0.847 (3193, 1785) | 0.881 [0.860, 0.901], PR 0.910 (1198, 728) | 0.835 [0.736, 0.915], PR 0.934 (113, 85) |
| batch:retrained:usgs_t0_t15 | 0.580 [0.562, 0.598], PR 0.665 (3193, 1785) | 0.544 [0.515, 0.574], PR 0.695 (1198, 728) | 0.790 [0.709, 0.868], PR 0.931 (113, 85) |
| batch:frozen:usgs_t0_t15 | 0.587 [0.568, 0.605], PR 0.671 (3193, 1785) | 0.558 [0.527, 0.588], PR 0.703 (1198, 728) | 0.792 [0.709, 0.866], PR 0.931 (113, 85) |
| online:test-then-train:usgs_t0_t15 | 0.532 [0.512, 0.551], PR 0.635 (3193, 1785) | 0.556 [0.523, 0.587], PR 0.689 (1198, 728) | 0.815 [0.736, 0.896], PR 0.936 (113, 85) |
| logistic:retrained:usgs_t0_t15 | 0.852 [0.838, 0.864], PR 0.864 (3193, 1785) | 0.879 [0.858, 0.898], PR 0.909 (1198, 728) | 0.907 [0.839, 0.961], PR 0.968 (113, 85) |
| logistic_full:retrained:usgs_t0_t15 | 0.894 [0.883, 0.904], PR 0.906 (3193, 1785) | 0.920 [0.903, 0.936], PR 0.942 (1198, 728) | 0.962 [0.918, 0.991], PR 0.987 (113, 85) |

### By magnitude: differences of ROC AUC (a minus b, paired bootstrap of days within the subset; exploratory, no correction for the number of intervals)

| a | b | M4.5-4.9 | M5.0-5.9 | M6.0+ |
|---|---|---|---|---|
| batch:retrained:usgs_t0 | batch:retrained:usgs | +0.003 [-0.012, 0.018] | -0.005 [-0.024, 0.014] | -0.008 [-0.054, 0.047] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs_t0 | +0.038 [0.022, 0.055] | +0.059 [0.035, 0.083] | +0.209 [0.098, 0.317] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs | +0.041 [0.023, 0.059] | +0.054 [0.026, 0.082] | +0.201 [0.104, 0.302] |
| batch:retrained:usgs_t0_t15 | batch:retrained:all_posts | -0.163 [-0.187, -0.137] | -0.238 [-0.276, -0.202] | -0.029 [-0.116, 0.057] |
| online:test-then-train:usgs_t0 | online:test-then-train:usgs | -0.009 [-0.021, 0.002] | -0.013 [-0.026, 0.000] | +0.005 [-0.015, 0.024] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs_t0 | +0.033 [0.011, 0.052] | +0.085 [0.055, 0.115] | +0.209 [0.095, 0.303] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs | +0.024 [-0.000, 0.047] | +0.073 [0.040, 0.104] | +0.214 [0.100, 0.312] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:all_posts | -0.197 [-0.219, -0.177] | -0.205 [-0.240, -0.171] | +0.026 [-0.061, 0.109] |
| logistic:retrained:usgs_t0 | logistic:retrained:usgs | -0.000 [-0.002, 0.001] | -0.001 [-0.003, 0.001] | +0.005 [-0.006, 0.015] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0 | +0.007 [0.004, 0.010] | +0.001 [-0.003, 0.005] | +0.043 [0.012, 0.081] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs | +0.006 [0.003, 0.009] | -0.000 [-0.004, 0.004] | +0.048 [0.014, 0.087] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:all_posts | -0.007 [-0.013, -0.001] | -0.008 [-0.016, -0.001] | +0.009 [-0.017, 0.035] |
| batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | -0.006 [-0.017, 0.004] | -0.013 [-0.026, -0.001] | -0.002 [-0.023, 0.017] |
| online:test-then-train:usgs_t0_t15 | batch:retrained:usgs_t0_t15 | -0.048 [-0.070, -0.026] | +0.012 [-0.026, 0.051] | +0.025 [-0.036, 0.096] |
| batch:retrained:usgs_t0_t15 | magnitude:retrained | +0.041 [0.023, 0.059] | +0.054 [0.026, 0.082] | +0.201 [0.104, 0.302] |
| online:test-then-train:usgs_t0_t15 | magnitude:retrained | -0.007 [-0.035, 0.017] | +0.066 [0.024, 0.107] | +0.226 [0.109, 0.356] |
| batch:retrained:usgs_t0_t15 | location:retrained | -0.260 [-0.283, -0.239] | -0.337 [-0.375, -0.300] | -0.045 [-0.171, 0.091] |
| online:test-then-train:usgs_t0_t15 | location:retrained | -0.308 [-0.331, -0.287] | -0.325 [-0.363, -0.285] | -0.020 [-0.148, 0.123] |
| batch:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.271 [-0.292, -0.251] | -0.334 [-0.370, -0.301] | -0.117 [-0.209, -0.022] |
| online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.319 [-0.341, -0.299] | -0.323 [-0.360, -0.284] | -0.092 [-0.186, 0.019] |
| logistic:retrained:usgs | location:retrained | +0.004 [0.003, 0.006] | -0.002 [-0.006, 0.002] | +0.024 [-0.009, 0.056] |
| logistic_full:retrained:usgs_t0_t15 | logistic_full:retrained:usgs | +0.002 [-0.000, 0.004] | -0.003 [-0.006, -0.000] | +0.014 [-0.000, 0.034] |
| logistic_full:retrained:usgs | logistic:retrained:usgs | +0.047 [0.040, 0.055] | +0.044 [0.033, 0.056] | +0.089 [0.046, 0.135] |

## By distance to the place named by USGS (scenario usgs_t0_t15 and references): ROC AUC [95% CI], PR AUC

| series | near (<=100 km) (n, covered) | far (>100 km) (n, covered) | no named place (n, covered) |
|---|---|---|---|
| prior:retrained | 0.475 [0.434, 0.515], PR 0.869 (2000, 1751) | 0.499 [0.464, 0.532], PR 0.609 (1214, 738) | 0.463 [0.402, 0.522], PR 0.082 (1290, 109) |
| magnitude:retrained | 0.636 [0.599, 0.671], PR 0.920 (2000, 1751) | 0.587 [0.556, 0.618], PR 0.698 (1214, 738) | 0.500 [0.442, 0.561], PR 0.119 (1290, 109) |
| magnitude:frozen | 0.653 [0.618, 0.685], PR 0.919 (2000, 1751) | 0.592 [0.560, 0.622], PR 0.692 (1214, 738) | 0.507 [0.449, 0.568], PR 0.119 (1290, 109) |
| location:retrained | 0.696 [0.661, 0.731], PR 0.934 (2000, 1751) | 0.629 [0.596, 0.662], PR 0.733 (1214, 738) | 0.775 [0.728, 0.816], PR 0.243 (1290, 109) |
| batch:retrained:usgs_t0_t15 | 0.657 [0.624, 0.690], PR 0.931 (2000, 1751) | 0.584 [0.550, 0.614], PR 0.695 (1214, 738) | 0.537 [0.475, 0.598], PR 0.158 (1290, 109) |
| batch:frozen:usgs_t0_t15 | 0.675 [0.641, 0.708], PR 0.935 (2000, 1751) | 0.594 [0.562, 0.626], PR 0.702 (1214, 738) | 0.569 [0.514, 0.629], PR 0.167 (1290, 109) |
| online:test-then-train:usgs_t0_t15 | 0.583 [0.548, 0.620], PR 0.914 (2000, 1751) | 0.528 [0.495, 0.560], PR 0.663 (1214, 738) | 0.562 [0.507, 0.621], PR 0.157 (1290, 109) |
| logistic:retrained:usgs_t0_t15 | 0.741 [0.710, 0.772], PR 0.950 (2000, 1751) | 0.664 [0.631, 0.698], PR 0.767 (1214, 738) | 0.784 [0.742, 0.822], PR 0.254 (1290, 109) |
| logistic_full:retrained:usgs_t0_t15 | 0.765 [0.735, 0.795], PR 0.958 (2000, 1751) | 0.711 [0.680, 0.742], PR 0.796 (1214, 738) | 0.766 [0.722, 0.806], PR 0.232 (1290, 109) |

### By distance to the place named by USGS: differences of ROC AUC (a minus b, paired bootstrap of days within the subset; exploratory, no correction for the number of intervals)

| a | b | near (<=100 km) | far (>100 km) | no named place |
|---|---|---|---|---|
| batch:retrained:usgs_t0 | batch:retrained:usgs | -0.002 [-0.022, 0.018] | +0.007 [-0.007, 0.020] | +0.009 [-0.017, 0.035] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs_t0 | +0.023 [-0.002, 0.048] | -0.010 [-0.028, 0.009] | +0.028 [-0.007, 0.071] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs | +0.021 [-0.006, 0.048] | -0.003 [-0.024, 0.019] | +0.037 [-0.005, 0.083] |
| batch:retrained:usgs_t0_t15 | batch:retrained:all_posts | +0.047 [0.000, 0.093] | -0.020 [-0.064, 0.021] | -0.146 [-0.210, -0.082] |
| online:test-then-train:usgs_t0 | online:test-then-train:usgs | -0.006 [-0.029, 0.018] | -0.010 [-0.027, 0.006] | -0.017 [-0.043, 0.005] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs_t0 | -0.001 [-0.036, 0.036] | -0.023 [-0.053, 0.006] | +0.085 [0.035, 0.143] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs | -0.007 [-0.046, 0.033] | -0.033 [-0.064, 0.000] | +0.068 [0.010, 0.127] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:all_posts | -0.005 [-0.054, 0.043] | -0.054 [-0.094, -0.016] | -0.097 [-0.164, -0.033] |
| logistic:retrained:usgs_t0 | logistic:retrained:usgs | +0.000 [-0.003, 0.004] | -0.000 [-0.004, 0.004] | -0.001 [-0.005, 0.003] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0 | +0.016 [0.009, 0.023] | +0.002 [-0.004, 0.009] | +0.006 [-0.002, 0.015] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs | +0.017 [0.009, 0.024] | +0.002 [-0.005, 0.009] | +0.005 [-0.003, 0.015] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:all_posts | -0.003 [-0.019, 0.013] | -0.000 [-0.017, 0.015] | -0.015 [-0.029, -0.004] |
| batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | -0.018 [-0.033, -0.004] | -0.011 [-0.022, 0.002] | -0.032 [-0.052, -0.014] |
| online:test-then-train:usgs_t0_t15 | batch:retrained:usgs_t0_t15 | -0.073 [-0.113, -0.030] | -0.056 [-0.091, -0.020] | +0.026 [-0.037, 0.093] |
| batch:retrained:usgs_t0_t15 | magnitude:retrained | +0.021 [-0.006, 0.048] | -0.003 [-0.024, 0.019] | +0.037 [-0.005, 0.083] |
| online:test-then-train:usgs_t0_t15 | magnitude:retrained | -0.053 [-0.102, -0.001] | -0.059 [-0.097, -0.022] | +0.062 [-0.006, 0.131] |
| batch:retrained:usgs_t0_t15 | location:retrained | -0.039 [-0.086, 0.006] | -0.045 [-0.090, 0.002] | -0.239 [-0.308, -0.165] |
| online:test-then-train:usgs_t0_t15 | location:retrained | -0.112 [-0.157, -0.061] | -0.101 [-0.145, -0.055] | -0.213 [-0.282, -0.141] |
| batch:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.084 [-0.122, -0.049] | -0.080 [-0.120, -0.042] | -0.248 [-0.308, -0.190] |
| online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.157 [-0.197, -0.112] | -0.136 [-0.174, -0.096] | -0.222 [-0.291, -0.157] |
| logistic:retrained:usgs | location:retrained | +0.029 [0.018, 0.039] | +0.033 [0.022, 0.047] | +0.004 [-0.012, 0.021] |
| logistic_full:retrained:usgs_t0_t15 | logistic_full:retrained:usgs | +0.008 [0.001, 0.016] | +0.000 [-0.007, 0.008] | +0.005 [-0.005, 0.017] |
| logistic_full:retrained:usgs | logistic:retrained:usgs | +0.032 [0.015, 0.051] | +0.049 [0.037, 0.061] | -0.018 [-0.028, -0.007] |

## By month of 2025 (drift; scenario usgs_t0_t15): ROC AUC

| month | n | covered | prior:retrained | magnitude:retrained | magnitude:frozen | location:retrained | batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | logistic_full:retrained:usgs_t0_t15 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2025-01 | 430 | 0.602 | 0.500 | 0.544 | 0.544 | 0.843 | 0.588 | 0.588 | 0.571 | 0.857 | 0.889 |
| 2025-02 | 382 | 0.568 | 0.500 | 0.554 | 0.554 | 0.878 | 0.589 | 0.587 | 0.542 | 0.882 | 0.918 |
| 2025-03 | 412 | 0.546 | 0.500 | 0.539 | 0.539 | 0.854 | 0.594 | 0.607 | 0.551 | 0.865 | 0.921 |
| 2025-04 | 358 | 0.561 | 0.500 | 0.462 | 0.462 | 0.876 | 0.566 | 0.572 | 0.591 | 0.873 | 0.911 |
| 2025-05 | 400 | 0.570 | 0.500 | 0.572 | 0.572 | 0.875 | 0.586 | 0.586 | 0.532 | 0.885 | 0.930 |
| 2025-06 | 126 | 0.579 | 0.500 | 0.546 | 0.546 | 0.837 | 0.616 | 0.617 | 0.445 | 0.837 | 0.864 |
| 2025-07 | 416 | 0.577 | 0.500 | 0.568 | 0.568 | 0.840 | 0.629 | 0.632 | 0.575 | 0.863 | 0.922 |
| 2025-08 | 374 | 0.602 | 0.500 | 0.587 | 0.587 | 0.822 | 0.615 | 0.613 | 0.575 | 0.841 | 0.890 |
| 2025-09 | 399 | 0.571 | 0.500 | 0.542 | 0.542 | 0.786 | 0.585 | 0.581 | 0.537 | 0.797 | 0.862 |
| 2025-10 | 424 | 0.599 | 0.500 | 0.551 | 0.551 | 0.853 | 0.571 | 0.582 | 0.548 | 0.861 | 0.901 |
| 2025-11 | 398 | 0.580 | 0.500 | 0.545 | 0.545 | 0.848 | 0.606 | 0.604 | 0.563 | 0.869 | 0.901 |
| 2025-12 | 385 | 0.564 | 0.500 | 0.561 | 0.561 | 0.886 | 0.574 | 0.586 | 0.533 | 0.893 | 0.913 |

## Each input column by itself (2025, no model): ROC AUC

Above 0.5: larger values go with covered earthquakes; below 0.5: with not covered ones. all_<column>: counted on all posts (no bot filter).

| column | ROC AUC | share of earthquakes with a value > 0 |
|---|---|---|
| mag | 0.548 | 1.000 |
| depth_km | 0.579 | 1.000 |
| latitude | 0.713 | 0.465 |
| longitude | 0.571 | 0.625 |
| hour_utc | 0.495 | 0.961 |
| hour_local | 0.521 | 0.951 |
| weekday | 0.499 | 0.849 |
| place_distance_km | 0.696 | 0.711 |
| window_complete | 0.500 | 1.000 |
| t0_base_per_min | 0.497 | 1.000 |
| t0_posts_60m | 0.497 | 1.000 |
| t15_posts_all | 0.617 | 1.000 |
| t15_posts | 0.537 | 0.998 |
| t15_authors | 0.537 | 0.998 |
| t15_lift | 0.543 | 0.998 |
| t15_peak_per_min | 0.535 | 0.998 |
| t15_peak_minute | 0.507 | 0.850 |
| t15_posts_place | 0.564 | 0.103 |
| t15_concurrent_quakes | 0.501 | 0.378 |
| all_t0_base_per_min | 0.495 | 1.000 |
| all_t0_posts_60m | 0.505 | 1.000 |
| all_t15_posts_all | 0.617 | 1.000 |
| all_t15_posts | 0.617 | 1.000 |
| all_t15_authors | 0.601 | 1.000 |
| all_t15_lift | 0.625 | 1.000 |
| all_t15_peak_per_min | 0.616 | 1.000 |
| all_t15_peak_minute | 0.466 | 0.897 |
| all_t15_posts_place | 0.751 | 0.661 |

## Inputs per month (no model): drift of the data

| month | earthquakes | labelled | covered share | median t0_base_per_min | median t15_posts |
|---|---|---|---|---|---|
| 2024-01 | 623 | 424 | 0.351 | 0.191 | 3 |
| 2024-02 | 508 | 370 | 0.359 | 0.209 | 3.0 |
| 2024-03 | 509 | 368 | 0.378 | 0.206 | 3 |
| 2024-04 | 705 | 409 | 0.379 | 0.201 | 3 |
| 2024-05 | 546 | 415 | 0.479 | 0.104 | 1.0 |
| 2024-06 | 507 | 398 | 0.548 | 0.129 | 1 |
| 2024-07 | 474 | 366 | 0.557 | 0.103 | 1.5 |
| 2024-08 | 450 | 335 | 0.630 | 0.205 | 3.0 |
| 2024-09 | 481 | 379 | 0.604 | 0.235 | 3 |
| 2024-10 | 522 | 394 | 0.576 | 0.221 | 3.0 |
| 2024-11 | 487 | 363 | 0.584 | 0.538 | 8 |
| 2024-12 | 585 | 412 | 0.585 | 0.642 | 9 |
| 2025-01 | 655 | 430 | 0.602 | 0.684 | 9 |
| 2025-02 | 571 | 382 | 0.568 | 0.715 | 10 |
| 2025-03 | 539 | 412 | 0.546 | 0.631 | 9 |
| 2025-04 | 600 | 358 | 0.561 | 1.111 | 15.0 |
| 2025-05 | 595 | 400 | 0.570 | 0.568 | 8 |
| 2025-06 | 553 | 126 | 0.579 | 0.488 | 7 |
| 2025-07 | 1321 | 416 | 0.577 | 0.833 | 19 |
| 2025-08 | 983 | 374 | 0.602 | 0.614 | 9 |
| 2025-09 | 802 | 399 | 0.571 | 0.555 | 8.0 |
| 2025-10 | 756 | 424 | 0.599 | 0.462 | 7.0 |
| 2025-11 | 622 | 398 | 0.580 | 0.445 | 7.0 |
| 2025-12 | 562 | 385 | 0.564 | 0.466 | 7.0 |
