# Media-coverage models: evaluation on 2025 (docs/model_evaluation.md)

Quakes: all. All labelled earthquakes, the 5428 aftershocks too (a stronger or equal earthquake within 250 km in the 48 h before): the models learn from them and they are scored; the subsets independent / aftershock show why the default leaves them out.

Earthquakes scored: 8168 (T0 in 2025, with a label), covered: 5594 (0.685). Labels known 48 h after T0. Batch model: `spark_ml` on mag, t15_posts, t15_lift, t15_posts_place, t0_posts_60m, t15_concurrent_quakes; online model inputs: concurrent, log_before, log_lift, log_place, log_posts, mag. Batch retrained 12 times (start of each test period); frozen = trained once on the labels known on 2025-01-01. References: prior = share of covered earthquakes; magnitude = logistic regression on the magnitude; location = share of covered earthquakes in the 10° cell of the epicentre; logistic = logistic regression on that location share, the magnitude and the Bluesky inputs of the batch placeholder (per scenario); logistic_full = logistic + log depth, log distance to the place named by USGS and no named place (scenarios usgs and usgs_t0_t15). 95% intervals: 1000 bootstrap samples of whole days (seed 20261212). Python 3.8.10, Spark 3.5.3.

## All of 2025

| model | scheme | scenario | ROC AUC [95% CI] | PR AUC [95% CI] | Brier [95% CI] | log loss | precision / recall / F1 at P >= 0.5 | fit s (mean / max) |
|---|---|---|---|---|---|---|---|---|
| prior | retrained | - | 0.515 [0.495, 0.535] | 0.681 [0.653, 0.716] | 0.230 [0.225, 0.234] | 0.652 | 0.685 / 1.000 / 0.813 | 0.0 / 0.0 |
| magnitude | retrained | - | 0.526 [0.508, 0.544] | 0.702 [0.673, 0.732] | 0.229 [0.225, 0.234] | 0.651 | 0.688 / 0.947 / 0.797 | 0.0 / 0.1 |
| magnitude | frozen | - | 0.536 [0.522, 0.550] | 0.706 [0.674, 0.741] | 0.241 [0.238, 0.243] | 0.674 | 0.712 / 0.577 / 0.637 | 0.0 / 0.0 |
| location | retrained | - | 0.828 [0.805, 0.851] | 0.895 [0.882, 0.908] | 0.157 [0.146, 0.170] | 0.484 | 0.829 / 0.853 / 0.841 | 0.0 / 0.0 |
| batch | retrained | usgs | 0.526 [0.508, 0.544] | 0.702 [0.673, 0.732] | 0.229 [0.225, 0.234] | 0.651 | 0.688 / 0.947 / 0.797 | 1.4 / 6.9 |
| batch | frozen | usgs | 0.536 [0.522, 0.550] | 0.706 [0.674, 0.741] | 0.241 [0.238, 0.243] | 0.674 | 0.712 / 0.577 / 0.637 | 0.6 / 0.6 |
| online | test-then-train | usgs | 0.554 [0.531, 0.578] | 0.725 [0.693, 0.753] | 0.216 [0.205, 0.227] | 0.623 | 0.685 / 0.996 / 0.812 | - |
| logistic | retrained | usgs | 0.832 [0.807, 0.855] | 0.899 [0.886, 0.911] | 0.162 [0.147, 0.179] | 0.495 | 0.854 / 0.805 / 0.829 | 0.0 / 0.1 |
| logistic_full | retrained | usgs | 0.877 [0.857, 0.896] | 0.927 [0.918, 0.937] | 0.135 [0.122, 0.150] | 0.422 | 0.877 / 0.842 / 0.859 | 0.1 / 0.1 |
| batch | retrained | usgs_t0 | 0.596 [0.552, 0.647] | 0.767 [0.699, 0.832] | 0.214 [0.197, 0.227] | 0.618 | 0.685 / 0.994 / 0.811 | 0.6 / 0.6 |
| batch | frozen | usgs_t0 | 0.590 [0.546, 0.641] | 0.762 [0.691, 0.826] | 0.221 [0.206, 0.232] | 0.633 | 0.689 / 0.963 / 0.803 | 0.5 / 0.5 |
| online | test-then-train | usgs_t0 | 0.592 [0.544, 0.647] | 0.775 [0.703, 0.839] | 0.210 [0.190, 0.226] | 0.608 | 0.686 / 0.989 / 0.810 | - |
| logistic | retrained | usgs_t0 | 0.843 [0.826, 0.859] | 0.905 [0.890, 0.918] | 0.149 [0.140, 0.158] | 0.460 | 0.843 / 0.840 / 0.842 | 0.0 / 0.1 |
| batch | retrained | usgs_t0_t15 | 0.651 [0.607, 0.700] | 0.829 [0.778, 0.877] | 0.200 [0.178, 0.216] | 0.571 | 0.692 / 0.928 / 0.793 | 0.7 / 0.8 |
| batch | frozen | usgs_t0_t15 | 0.656 [0.613, 0.705] | 0.832 [0.780, 0.880] | 0.206 [0.184, 0.222] | 0.584 | 0.778 / 0.538 / 0.636 | 0.7 / 0.7 |
| online | test-then-train | usgs_t0_t15 | 0.652 [0.609, 0.697] | 0.828 [0.779, 0.873] | 0.201 [0.182, 0.216] | 0.581 | 0.693 / 0.928 / 0.793 | - |
| logistic | retrained | usgs_t0_t15 | 0.874 [0.857, 0.892] | 0.931 [0.910, 0.950] | 0.131 [0.118, 0.142] | 0.408 | 0.856 / 0.865 / 0.861 | 0.0 / 0.1 |
| logistic_full | retrained | usgs_t0_t15 | 0.908 [0.895, 0.920] | 0.950 [0.936, 0.963] | 0.109 [0.098, 0.118] | 0.350 | 0.876 / 0.907 / 0.891 | 0.1 / 0.1 |
| batch | retrained | all_posts | 0.775 [0.745, 0.809] | 0.883 [0.847, 0.917] | 0.172 [0.153, 0.186] | 0.512 | 0.805 / 0.840 / 0.822 | 0.7 / 0.9 |
| batch | frozen | all_posts | 0.779 [0.748, 0.812] | 0.884 [0.849, 0.918] | 0.172 [0.154, 0.187] | 0.515 | 0.805 / 0.841 / 0.823 | 0.6 / 0.6 |
| online | test-then-train | all_posts | 0.760 [0.722, 0.793] | 0.873 [0.835, 0.908] | 0.179 [0.162, 0.196] | 0.533 | 0.787 / 0.833 / 0.809 | - |
| logistic | retrained | all_posts | 0.869 [0.855, 0.882] | 0.923 [0.906, 0.937] | 0.129 [0.120, 0.138] | 0.406 | 0.843 / 0.886 / 0.864 | 0.1 / 0.1 |

## Differences (a minus b, paired bootstrap of days)

| a | b | ROC AUC [95% CI] | PR AUC [95% CI] | Brier [95% CI] |
|---|---|---|---|---|
| batch:retrained:usgs_t0 | batch:retrained:usgs | +0.070 [0.022, 0.126] | +0.065 [0.017, 0.105] | -0.015 [-0.027, -0.006] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs_t0 | +0.056 [0.043, 0.068] | +0.062 [0.043, 0.088] | -0.015 [-0.019, -0.010] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs | +0.125 [0.077, 0.181] | +0.128 [0.095, 0.152] | -0.029 [-0.046, -0.017] |
| batch:retrained:usgs_t0_t15 | batch:retrained:all_posts | -0.123 [-0.148, -0.100] | -0.053 [-0.073, -0.036] | +0.028 [0.023, 0.033] |
| online:test-then-train:usgs_t0 | online:test-then-train:usgs | +0.039 [-0.008, 0.101] | +0.050 [-0.006, 0.098] | -0.005 [-0.015, 0.001] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs_t0 | +0.060 [0.040, 0.082] | +0.052 [0.033, 0.087] | -0.010 [-0.014, -0.006] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs | +0.098 [0.049, 0.152] | +0.102 [0.063, 0.135] | -0.015 [-0.024, -0.007] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:all_posts | -0.107 [-0.141, -0.071] | -0.045 [-0.066, -0.026] | +0.021 [0.006, 0.031] |
| logistic:retrained:usgs_t0 | logistic:retrained:usgs | +0.011 [0.002, 0.023] | +0.006 [0.001, 0.012] | -0.013 [-0.025, -0.004] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0 | +0.031 [0.012, 0.054] | +0.026 [0.013, 0.038] | -0.018 [-0.032, -0.006] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs | +0.042 [0.015, 0.077] | +0.032 [0.014, 0.049] | -0.031 [-0.057, -0.011] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:all_posts | +0.005 [-0.004, 0.015] | +0.008 [-0.000, 0.014] | +0.001 [-0.004, 0.006] |
| batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | -0.005 [-0.014, 0.004] | -0.002 [-0.006, 0.002] | -0.006 [-0.008, -0.004] |
| online:test-then-train:usgs_t0_t15 | batch:retrained:usgs_t0_t15 | +0.001 [-0.016, 0.018] | -0.002 [-0.009, 0.007] | +0.001 [-0.002, 0.004] |
| batch:retrained:usgs_t0_t15 | magnitude:retrained | +0.125 [0.077, 0.181] | +0.128 [0.095, 0.152] | -0.029 [-0.046, -0.017] |
| online:test-then-train:usgs_t0_t15 | magnitude:retrained | +0.126 [0.080, 0.179] | +0.126 [0.095, 0.150] | -0.028 [-0.043, -0.017] |
| batch:retrained:usgs_t0_t15 | location:retrained | -0.177 [-0.237, -0.108] | -0.065 [-0.117, -0.022] | +0.042 [0.011, 0.067] |
| online:test-then-train:usgs_t0_t15 | location:retrained | -0.176 [-0.234, -0.109] | -0.067 [-0.116, -0.024] | +0.043 [0.013, 0.068] |
| batch:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.223 [-0.259, -0.186] | -0.101 [-0.137, -0.071] | +0.069 [0.059, 0.080] |
| online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.222 [-0.256, -0.189] | -0.103 [-0.137, -0.075] | +0.070 [0.060, 0.080] |
| logistic:retrained:usgs | location:retrained | +0.004 [0.001, 0.007] | +0.004 [0.001, 0.007] | +0.004 [-0.000, 0.008] |
| logistic_full:retrained:usgs_t0_t15 | logistic_full:retrained:usgs | +0.031 [0.011, 0.058] | +0.022 [0.009, 0.037] | -0.027 [-0.050, -0.010] |
| logistic_full:retrained:usgs | logistic:retrained:usgs | +0.045 [0.037, 0.052] | +0.028 [0.022, 0.034] | -0.026 [-0.030, -0.022] |

## By magnitude (scenario usgs_t0_t15 and references): ROC AUC [95% CI], PR AUC

| series | M4.5-4.9 (n, covered) | M5.0-5.9 (n, covered) | M6.0+ (n, covered) |
|---|---|---|---|
| prior:retrained | 0.519 [0.499, 0.541], PR 0.674 (6117, 4137) | 0.494 [0.460, 0.531], PR 0.692 (1912, 1347) | 0.636 [0.533, 0.728], PR 0.874 (139, 110) |
| magnitude:retrained | 0.528 [0.508, 0.548], PR 0.690 (6117, 4137) | 0.469 [0.434, 0.506], PR 0.695 (1912, 1347) | 0.613 [0.501, 0.723], PR 0.860 (139, 110) |
| magnitude:frozen | 0.538 [0.523, 0.552], PR 0.698 (6117, 4137) | 0.486 [0.456, 0.512], PR 0.703 (1912, 1347) | 0.540 [0.441, 0.635], PR 0.827 (139, 110) |
| location:retrained | 0.822 [0.799, 0.844], PR 0.886 (6117, 4137) | 0.856 [0.826, 0.887], PR 0.923 (1912, 1347) | 0.816 [0.721, 0.904], PR 0.939 (139, 110) |
| batch:retrained:usgs_t0_t15 | 0.649 [0.607, 0.696], PR 0.822 (6117, 4137) | 0.649 [0.582, 0.713], PR 0.846 (1912, 1347) | 0.808 [0.729, 0.874], PR 0.949 (139, 110) |
| batch:frozen:usgs_t0_t15 | 0.653 [0.613, 0.699], PR 0.825 (6117, 4137) | 0.648 [0.579, 0.716], PR 0.846 (1912, 1347) | 0.798 [0.720, 0.866], PR 0.947 (139, 110) |
| online:test-then-train:usgs_t0_t15 | 0.644 [0.603, 0.687], PR 0.818 (6117, 4137) | 0.660 [0.602, 0.718], PR 0.844 (1912, 1347) | 0.818 [0.738, 0.887], PR 0.949 (139, 110) |
| logistic:retrained:usgs_t0_t15 | 0.866 [0.848, 0.884], PR 0.923 (6117, 4137) | 0.897 [0.873, 0.916], PR 0.947 (1912, 1347) | 0.917 [0.858, 0.963], PR 0.977 (139, 110) |
| logistic_full:retrained:usgs_t0_t15 | 0.900 [0.886, 0.913], PR 0.943 (6117, 4137) | 0.929 [0.912, 0.942], PR 0.964 (1912, 1347) | 0.967 [0.934, 0.990], PR 0.991 (139, 110) |

### By magnitude: differences of ROC AUC (a minus b, paired bootstrap of days within the subset; exploratory, no correction for the number of intervals)

| a | b | M4.5-4.9 | M5.0-5.9 | M6.0+ |
|---|---|---|---|---|
| batch:retrained:usgs_t0 | batch:retrained:usgs | +0.074 [0.024, 0.129] | +0.106 [0.021, 0.199] | -0.005 [-0.094, 0.089] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs_t0 | +0.048 [0.035, 0.061] | +0.073 [0.051, 0.099] | +0.200 [0.085, 0.333] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs | +0.122 [0.074, 0.174] | +0.179 [0.098, 0.269] | +0.195 [0.075, 0.307] |
| batch:retrained:usgs_t0_t15 | batch:retrained:all_posts | -0.113 [-0.137, -0.090] | -0.156 [-0.201, -0.120] | -0.029 [-0.109, 0.050] |
| online:test-then-train:usgs_t0 | online:test-then-train:usgs | +0.033 [-0.009, 0.087] | +0.066 [-0.013, 0.161] | +0.047 [-0.028, 0.134] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs_t0 | +0.050 [0.029, 0.072] | +0.092 [0.060, 0.128] | +0.192 [0.071, 0.313] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs | +0.083 [0.039, 0.132] | +0.158 [0.079, 0.240] | +0.239 [0.107, 0.371] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:all_posts | -0.107 [-0.139, -0.073] | -0.117 [-0.169, -0.074] | -0.025 [-0.093, 0.040] |
| logistic:retrained:usgs_t0 | logistic:retrained:usgs | +0.009 [0.001, 0.020] | +0.012 [0.001, 0.025] | +0.012 [-0.003, 0.027] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0 | +0.031 [0.013, 0.053] | +0.031 [0.007, 0.056] | +0.080 [0.031, 0.127] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs | +0.040 [0.015, 0.073] | +0.042 [0.010, 0.081] | +0.092 [0.036, 0.147] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:all_posts | +0.004 [-0.005, 0.013] | +0.007 [-0.006, 0.019] | +0.025 [-0.006, 0.058] |
| batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | -0.004 [-0.017, 0.009] | +0.001 [-0.016, 0.018] | +0.010 [-0.013, 0.034] |
| online:test-then-train:usgs_t0_t15 | batch:retrained:usgs_t0_t15 | -0.005 [-0.026, 0.013] | +0.012 [-0.016, 0.042] | +0.010 [-0.053, 0.080] |
| batch:retrained:usgs_t0_t15 | magnitude:retrained | +0.122 [0.074, 0.174] | +0.179 [0.098, 0.268] | +0.195 [0.075, 0.307] |
| online:test-then-train:usgs_t0_t15 | magnitude:retrained | +0.116 [0.069, 0.169] | +0.191 [0.112, 0.271] | +0.205 [0.071, 0.330] |
| batch:retrained:usgs_t0_t15 | location:retrained | -0.173 [-0.230, -0.108] | -0.208 [-0.293, -0.116] | -0.008 [-0.132, 0.113] |
| online:test-then-train:usgs_t0_t15 | location:retrained | -0.178 [-0.233, -0.115] | -0.196 [-0.275, -0.113] | +0.002 [-0.129, 0.132] |
| batch:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.216 [-0.251, -0.181] | -0.248 [-0.305, -0.195] | -0.109 [-0.185, -0.036] |
| online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.222 [-0.255, -0.191] | -0.237 [-0.290, -0.187] | -0.098 [-0.186, -0.015] |
| logistic:retrained:usgs | location:retrained | +0.003 [0.002, 0.005] | -0.001 [-0.006, 0.002] | +0.009 [-0.018, 0.033] |
| logistic_full:retrained:usgs_t0_t15 | logistic_full:retrained:usgs | +0.032 [0.012, 0.060] | +0.025 [0.005, 0.052] | +0.043 [0.013, 0.079] |
| logistic_full:retrained:usgs | logistic:retrained:usgs | +0.042 [0.035, 0.048] | +0.049 [0.036, 0.061] | +0.099 [0.054, 0.146] |

## By distance to the place named by USGS (scenario usgs_t0_t15 and references): ROC AUC [95% CI], PR AUC

| series | near (<=100 km) (n, covered) | far (>100 km) (n, covered) | no named place (n, covered) |
|---|---|---|---|
| prior:retrained | 0.480 [0.444, 0.519], PR 0.895 (3048, 2741) | 0.511 [0.465, 0.556], PR 0.788 (3378, 2691) | 0.424 [0.358, 0.494], PR 0.082 (1742, 162) |
| magnitude:retrained | 0.559 [0.524, 0.594], PR 0.919 (3048, 2741) | 0.553 [0.519, 0.590], PR 0.823 (3378, 2691) | 0.460 [0.417, 0.509], PR 0.113 (1742, 162) |
| magnitude:frozen | 0.625 [0.589, 0.658], PR 0.928 (3048, 2741) | 0.578 [0.551, 0.602], PR 0.834 (3378, 2691) | 0.504 [0.460, 0.549], PR 0.120 (1742, 162) |
| location:retrained | 0.689 [0.654, 0.726], PR 0.937 (3048, 2741) | 0.622 [0.570, 0.682], PR 0.874 (3378, 2691) | 0.779 [0.726, 0.823], PR 0.283 (1742, 162) |
| batch:retrained:usgs_t0_t15 | 0.624 [0.587, 0.661], PR 0.939 (3048, 2741) | 0.717 [0.644, 0.781], PR 0.916 (3378, 2691) | 0.515 [0.453, 0.583], PR 0.182 (1742, 162) |
| batch:frozen:usgs_t0_t15 | 0.680 [0.643, 0.717], PR 0.948 (3048, 2741) | 0.710 [0.638, 0.777], PR 0.914 (3378, 2691) | 0.574 [0.508, 0.633], PR 0.203 (1742, 162) |
| online:test-then-train:usgs_t0_t15 | 0.588 [0.552, 0.624], PR 0.933 (3048, 2741) | 0.688 [0.615, 0.755], PR 0.908 (3378, 2691) | 0.591 [0.523, 0.654], PR 0.173 (1742, 162) |
| logistic:retrained:usgs_t0_t15 | 0.743 [0.710, 0.777], PR 0.957 (3048, 2741) | 0.761 [0.700, 0.816], PR 0.930 (3378, 2691) | 0.784 [0.730, 0.828], PR 0.323 (1742, 162) |
| logistic_full:retrained:usgs_t0_t15 | 0.759 [0.729, 0.789], PR 0.964 (3048, 2741) | 0.794 [0.741, 0.840], PR 0.940 (3378, 2691) | 0.764 [0.708, 0.808], PR 0.293 (1742, 162) |

### By distance to the place named by USGS: differences of ROC AUC (a minus b, paired bootstrap of days within the subset; exploratory, no correction for the number of intervals)

| a | b | near (<=100 km) | far (>100 km) | no named place |
|---|---|---|---|---|
| batch:retrained:usgs_t0 | batch:retrained:usgs | +0.042 [0.014, 0.069] | +0.121 [0.039, 0.201] | +0.070 [0.016, 0.124] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs_t0 | +0.024 [-0.003, 0.051] | +0.043 [0.024, 0.064] | -0.014 [-0.060, 0.031] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs | +0.065 [0.033, 0.098] | +0.164 [0.079, 0.241] | +0.056 [0.003, 0.111] |
| batch:retrained:usgs_t0_t15 | batch:retrained:all_posts | +0.026 [-0.014, 0.066] | +0.017 [-0.010, 0.047] | -0.128 [-0.197, -0.068] |
| online:test-then-train:usgs_t0 | online:test-then-train:usgs | +0.045 [0.021, 0.069] | +0.091 [-0.000, 0.186] | +0.013 [-0.038, 0.071] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs_t0 | +0.026 [-0.009, 0.057] | +0.037 [0.004, 0.078] | +0.069 [0.005, 0.135] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs | +0.071 [0.033, 0.107] | +0.128 [0.029, 0.223] | +0.082 [0.022, 0.141] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:all_posts | +0.009 [-0.033, 0.047] | +0.006 [-0.038, 0.057] | -0.075 [-0.137, -0.018] |
| logistic:retrained:usgs_t0 | logistic:retrained:usgs | +0.005 [0.000, 0.011] | +0.031 [0.007, 0.059] | +0.001 [-0.004, 0.006] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0 | +0.027 [0.014, 0.040] | +0.094 [0.031, 0.155] | +0.007 [-0.002, 0.017] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs | +0.032 [0.018, 0.049] | +0.125 [0.040, 0.213] | +0.008 [-0.003, 0.019] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:all_posts | +0.009 [-0.005, 0.023] | +0.035 [0.007, 0.059] | -0.010 [-0.026, 0.004] |
| batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | -0.056 [-0.079, -0.033] | +0.007 [-0.007, 0.021] | -0.058 [-0.101, -0.015] |
| online:test-then-train:usgs_t0_t15 | batch:retrained:usgs_t0_t15 | -0.036 [-0.068, -0.005] | -0.029 [-0.056, -0.004] | +0.076 [0.015, 0.129] |
| batch:retrained:usgs_t0_t15 | magnitude:retrained | +0.065 [0.033, 0.098] | +0.164 [0.079, 0.241] | +0.056 [0.003, 0.111] |
| online:test-then-train:usgs_t0_t15 | magnitude:retrained | +0.029 [-0.012, 0.069] | +0.134 [0.046, 0.218] | +0.132 [0.050, 0.202] |
| batch:retrained:usgs_t0_t15 | location:retrained | -0.065 [-0.111, -0.015] | +0.095 [-0.018, 0.195] | -0.263 [-0.339, -0.179] |
| online:test-then-train:usgs_t0_t15 | location:retrained | -0.101 [-0.152, -0.052] | +0.066 [-0.051, 0.171] | -0.187 [-0.257, -0.116] |
| batch:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.119 [-0.158, -0.081] | -0.044 [-0.084, -0.011] | -0.269 [-0.336, -0.198] |
| online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.155 [-0.195, -0.115] | -0.073 [-0.118, -0.042] | -0.193 [-0.255, -0.130] |
| logistic:retrained:usgs | location:retrained | +0.022 [0.015, 0.029] | +0.014 [0.007, 0.023] | -0.003 [-0.013, 0.009] |
| logistic_full:retrained:usgs_t0_t15 | logistic_full:retrained:usgs | +0.027 [0.012, 0.044] | +0.124 [0.042, 0.205] | +0.008 [-0.004, 0.021] |
| logistic_full:retrained:usgs | logistic:retrained:usgs | +0.021 [0.005, 0.036] | +0.034 [0.024, 0.047] | -0.020 [-0.030, -0.011] |

## Independent earthquakes and aftershocks (scenario usgs_t0_t15 and references): ROC AUC [95% CI], PR AUC

| series | independent (n, covered) | aftershock (n, covered) |
|---|---|---|
| prior:retrained | 0.502 [0.485, 0.519], PR 0.577 (4504, 2598) | 0.517 [0.478, 0.561], PR 0.811 (3664, 2996) |
| magnitude:retrained | 0.535 [0.519, 0.552], PR 0.616 (4504, 2598) | 0.559 [0.525, 0.592], PR 0.844 (3664, 2996) |
| magnitude:frozen | 0.548 [0.532, 0.563], PR 0.617 (4504, 2598) | 0.584 [0.551, 0.615], PR 0.851 (3664, 2996) |
| location:retrained | 0.841 [0.829, 0.854], PR 0.854 (4504, 2598) | 0.813 [0.776, 0.856], PR 0.938 (3664, 2996) |
| batch:retrained:usgs_t0_t15 | 0.574 [0.560, 0.589], PR 0.682 (4504, 2598) | 0.721 [0.647, 0.782], PR 0.926 (3664, 2996) |
| batch:frozen:usgs_t0_t15 | 0.592 [0.576, 0.607], PR 0.693 (4504, 2598) | 0.723 [0.653, 0.785], PR 0.927 (3664, 2996) |
| online:test-then-train:usgs_t0_t15 | 0.561 [0.544, 0.577], PR 0.668 (4504, 2598) | 0.715 [0.650, 0.775], PR 0.923 (3664, 2996) |
| logistic:retrained:usgs_t0_t15 | 0.855 [0.844, 0.867], PR 0.874 (4504, 2598) | 0.883 [0.852, 0.911], PR 0.966 (3664, 2996) |
| logistic_full:retrained:usgs_t0_t15 | 0.899 [0.889, 0.908], PR 0.915 (4504, 2598) | 0.915 [0.892, 0.935], PR 0.975 (3664, 2996) |

### Independent earthquakes and aftershocks: differences of ROC AUC (a minus b, paired bootstrap of days within the subset; exploratory, no correction for the number of intervals)

| a | b | independent | aftershock |
|---|---|---|---|
| batch:retrained:usgs_t0 | batch:retrained:usgs | +0.002 [-0.013, 0.015] | +0.110 [0.040, 0.175] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs_t0 | +0.037 [0.027, 0.048] | +0.052 [0.033, 0.072] |
| batch:retrained:usgs_t0_t15 | batch:retrained:usgs | +0.039 [0.026, 0.052] | +0.162 [0.093, 0.223] |
| batch:retrained:usgs_t0_t15 | batch:retrained:all_posts | -0.182 [-0.201, -0.162] | -0.059 [-0.092, -0.030] |
| online:test-then-train:usgs_t0 | online:test-then-train:usgs | -0.006 [-0.017, 0.005] | +0.067 [-0.012, 0.147] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs_t0 | +0.043 [0.027, 0.059] | +0.055 [0.021, 0.095] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:usgs | +0.037 [0.021, 0.053] | +0.122 [0.039, 0.199] |
| online:test-then-train:usgs_t0_t15 | online:test-then-train:all_posts | -0.180 [-0.198, -0.163] | -0.045 [-0.091, 0.005] |
| logistic:retrained:usgs_t0 | logistic:retrained:usgs | -0.000 [-0.002, 0.001] | +0.018 [0.003, 0.035] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0 | +0.006 [0.004, 0.008] | +0.046 [0.013, 0.079] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:usgs | +0.006 [0.003, 0.008] | +0.064 [0.017, 0.113] |
| logistic:retrained:usgs_t0_t15 | logistic:retrained:all_posts | -0.009 [-0.014, -0.004] | +0.015 [-0.000, 0.030] |
| batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | -0.018 [-0.028, -0.006] | -0.003 [-0.018, 0.012] |
| online:test-then-train:usgs_t0_t15 | batch:retrained:usgs_t0_t15 | -0.013 [-0.032, 0.005] | -0.006 [-0.031, 0.021] |
| batch:retrained:usgs_t0_t15 | magnitude:retrained | +0.039 [0.026, 0.052] | +0.162 [0.093, 0.223] |
| online:test-then-train:usgs_t0_t15 | magnitude:retrained | +0.026 [0.005, 0.045] | +0.156 [0.091, 0.221] |
| batch:retrained:usgs_t0_t15 | location:retrained | -0.267 [-0.284, -0.249] | -0.092 [-0.197, -0.003] |
| online:test-then-train:usgs_t0_t15 | location:retrained | -0.280 [-0.299, -0.264] | -0.099 [-0.191, -0.009] |
| batch:retrained:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.281 [-0.298, -0.265] | -0.162 [-0.224, -0.116] |
| online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | -0.295 [-0.312, -0.278] | -0.168 [-0.220, -0.125] |
| logistic:retrained:usgs | location:retrained | +0.008 [0.005, 0.011] | +0.005 [0.002, 0.009] |
| logistic_full:retrained:usgs_t0_t15 | logistic_full:retrained:usgs | +0.002 [-0.000, 0.004] | +0.044 [0.011, 0.078] |
| logistic_full:retrained:usgs | logistic:retrained:usgs | +0.047 [0.041, 0.053] | +0.053 [0.038, 0.067] |

## By month of 2025 (drift; scenario usgs_t0_t15): ROC AUC

| month | n | covered | prior:retrained | magnitude:retrained | magnitude:frozen | location:retrained | batch:retrained:usgs_t0_t15 | batch:frozen:usgs_t0_t15 | online:test-then-train:usgs_t0_t15 | logistic:retrained:usgs_t0_t15 | logistic_full:retrained:usgs_t0_t15 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2025-01 | 655 | 0.656 | 0.500 | 0.524 | 0.524 | 0.856 | 0.556 | 0.556 | 0.554 | 0.870 | 0.894 |
| 2025-02 | 571 | 0.641 | 0.500 | 0.528 | 0.528 | 0.889 | 0.614 | 0.608 | 0.602 | 0.892 | 0.931 |
| 2025-03 | 539 | 0.575 | 0.500 | 0.534 | 0.534 | 0.831 | 0.578 | 0.596 | 0.553 | 0.859 | 0.901 |
| 2025-04 | 600 | 0.655 | 0.500 | 0.462 | 0.462 | 0.873 | 0.596 | 0.591 | 0.616 | 0.871 | 0.896 |
| 2025-05 | 595 | 0.607 | 0.500 | 0.558 | 0.558 | 0.826 | 0.630 | 0.628 | 0.605 | 0.864 | 0.904 |
| 2025-06 | 177 | 0.542 | 0.500 | 0.501 | 0.501 | 0.869 | 0.584 | 0.574 | 0.544 | 0.876 | 0.895 |
| 2025-07 | 1306 | 0.789 | 0.500 | 0.554 | 0.554 | 0.784 | 0.818 | 0.823 | 0.781 | 0.905 | 0.938 |
| 2025-08 | 983 | 0.775 | 0.500 | 0.551 | 0.551 | 0.790 | 0.684 | 0.683 | 0.619 | 0.822 | 0.862 |
| 2025-09 | 802 | 0.726 | 0.500 | 0.530 | 0.530 | 0.891 | 0.648 | 0.645 | 0.646 | 0.893 | 0.918 |
| 2025-10 | 756 | 0.685 | 0.500 | 0.522 | 0.522 | 0.862 | 0.572 | 0.579 | 0.554 | 0.862 | 0.909 |
| 2025-11 | 622 | 0.670 | 0.500 | 0.536 | 0.536 | 0.827 | 0.638 | 0.618 | 0.588 | 0.877 | 0.905 |
| 2025-12 | 562 | 0.584 | 0.500 | 0.573 | 0.573 | 0.868 | 0.630 | 0.648 | 0.600 | 0.885 | 0.914 |

## Each input column by itself (2025, no model): ROC AUC

Above 0.5: larger values go with covered earthquakes; below 0.5: with not covered ones. all_<column>: counted on all posts (no bot filter).

| column | ROC AUC | share of earthquakes with a value > 0 |
|---|---|---|
| mag | 0.536 | 1.000 |
| depth_km | 0.536 | 1.000 |
| latitude | 0.775 | 0.590 |
| longitude | 0.662 | 0.718 |
| hour_utc | 0.480 | 0.957 |
| hour_local | 0.518 | 0.956 |
| weekday | 0.510 | 0.865 |
| place_distance_km | 0.725 | 0.785 |
| window_complete | 0.500 | 1.000 |
| t0_base_per_min | 0.575 | 1.000 |
| t0_posts_60m | 0.586 | 1.000 |
| t15_posts_all | 0.654 | 1.000 |
| t15_posts | 0.607 | 0.998 |
| t15_authors | 0.607 | 0.998 |
| t15_lift | 0.550 | 0.998 |
| t15_peak_per_min | 0.593 | 0.998 |
| t15_peak_minute | 0.507 | 0.849 |
| t15_posts_place | 0.646 | 0.244 |
| t15_concurrent_quakes | 0.587 | 0.488 |
| all_t0_base_per_min | 0.585 | 1.000 |
| all_t0_posts_60m | 0.595 | 1.000 |
| all_t15_posts_all | 0.654 | 1.000 |
| all_t15_posts | 0.654 | 1.000 |
| all_t15_authors | 0.645 | 1.000 |
| all_t15_lift | 0.599 | 1.000 |
| all_t15_peak_per_min | 0.642 | 1.000 |
| all_t15_peak_minute | 0.479 | 0.891 |
| all_t15_posts_place | 0.772 | 0.716 |

## Inputs per month (no model): drift of the data

| month | earthquakes | labelled | covered share | median t0_base_per_min | median t15_posts |
|---|---|---|---|---|---|
| 2024-01 | 623 | 623 | 0.453 | 0.191 | 3 |
| 2024-02 | 508 | 508 | 0.378 | 0.209 | 3.0 |
| 2024-03 | 509 | 509 | 0.377 | 0.206 | 3 |
| 2024-04 | 705 | 705 | 0.491 | 0.201 | 3 |
| 2024-05 | 546 | 546 | 0.485 | 0.104 | 1.0 |
| 2024-06 | 507 | 507 | 0.554 | 0.129 | 1 |
| 2024-07 | 474 | 474 | 0.565 | 0.103 | 1.5 |
| 2024-08 | 450 | 450 | 0.656 | 0.205 | 3.0 |
| 2024-09 | 481 | 481 | 0.607 | 0.235 | 3 |
| 2024-10 | 522 | 522 | 0.557 | 0.221 | 3.0 |
| 2024-11 | 487 | 487 | 0.628 | 0.538 | 8 |
| 2024-12 | 585 | 585 | 0.610 | 0.642 | 9 |
| 2025-01 | 655 | 655 | 0.656 | 0.684 | 9 |
| 2025-02 | 571 | 571 | 0.641 | 0.715 | 10 |
| 2025-03 | 539 | 539 | 0.575 | 0.631 | 9 |
| 2025-04 | 600 | 600 | 0.655 | 1.111 | 15.0 |
| 2025-05 | 595 | 595 | 0.607 | 0.568 | 8 |
| 2025-06 | 553 | 177 | 0.542 | 0.488 | 7 |
| 2025-07 | 1321 | 1306 | 0.789 | 0.833 | 19 |
| 2025-08 | 983 | 983 | 0.775 | 0.614 | 9 |
| 2025-09 | 802 | 802 | 0.726 | 0.555 | 8.0 |
| 2025-10 | 756 | 756 | 0.685 | 0.462 | 7.0 |
| 2025-11 | 622 | 622 | 0.670 | 0.445 | 7.0 |
| 2025-12 | 562 | 562 | 0.584 | 0.466 | 7.0 |
