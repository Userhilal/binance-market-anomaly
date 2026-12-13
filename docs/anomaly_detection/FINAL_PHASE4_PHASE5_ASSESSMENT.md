# Final Technical Assessment — Phase 4 and Phase 5

**Project:** Binance Market Anomaly Detection  
**Assets:** BTCUSDT and ETHUSDT  
**Historical interval:** 1 minute  
**Historical period:** December 2025–November 2026  
**Study type:** Unsupervised anomaly detection; no labelled anomaly ground truth

## 1. Executive conclusion

The historical preparation and model-training pipelines executed successfully. Three detection approaches were evaluated:

1. A transparent rolling-Z-score composite rule baseline.
2. Per-symbol Isolation Forest.
3. Per-symbol MiniBatch K-Means distance scoring.

The current recommended experimental configuration is:

- **Isolation Forest:** primary candidate detector.
- **MiniBatch K-Means:** complementary detector, with score-drift monitoring.
- **Rule baseline:** interpretable reference detector, using a Z-score threshold of 4 for the current comparison.

This is a model-selection recommendation based on alert-rate behaviour, score distributions, model overlap and event case studies. It is **not** a claim that Isolation Forest has proven superior predictive accuracy: no labelled ground truth is available.

## 2. Data and processing summary

- Symbols: BTCUSDT and ETHUSDT.
- Interval: 1 minute.
- Period: 2025-12 through 2026-11.
- Historical source rows: 1,051,200 in total; 525,600 per symbol.
- Engineered feature rows: 1,051,200.
- Prepared/scored Phase 5 rows: 1,051,078.
- Phase 5 chronological split: 70% train, 15% validation, 15% test by timestamp per symbol.
- Within the training period, model fitting used the first 80%; thresholds were calibrated on the later 20%.
- Per symbol, the recorded fit sample was 50,000 rows and calibration sample was 25,642 rows.

The 122-row difference between engineered and prepared/scored datasets must be reconciled against the preparation filters before operational deployment. Do not assume the cause without checking the preparation code and audit.

## 3. Threshold sensitivity — rule baseline

The test-set candidate alert rates were:

| Z-score threshold | BTCUSDT | ETHUSDT |
|---:|---:|---:|
| 3 | 2.3887% | 2.4864% |
| 4 | 1.2026% | 1.3637% |
| 5 | 0.7218% | 0.8296% |
| 6 | 0.4846% | 0.5658% |

**Provisional baseline choice: threshold 4.**

It provides a middle-ground operating point for this experiment. Threshold 5 is a reasonable more-conservative sensitivity setting. Neither threshold is proven optimal without labelled events and an explicit operational cost function.

### Temporal stability caveat

At threshold 4, the reported training alert rates were 2.6930% for BTCUSDT and 3.0355% for ETHUSDT. Validation rates were 1.2901% and 1.6047%; test rates were 1.2026% and 1.3637%, respectively.

The training rates are materially higher than validation/test. Therefore, the rule baseline should **not** be described as having fully stable alert rates across all splits. Investigate time-varying feature distributions, rolling-window behaviour, and split-specific alert composition.

## 4. Machine-learning thresholds

The two unsupervised models used a 0.995 calibration quantile.

| Symbol | Detector | Frozen calibration threshold |
|---|---|---:|
| BTCUSDT | Isolation Forest score | 0.6311584299 |
| BTCUSDT | MiniBatch K-Means distance | 2.9301988076 |
| ETHUSDT | Isolation Forest score | 0.6325693082 |
| ETHUSDT | MiniBatch K-Means distance | 2.8972670699 |

These values are model- and symbol-specific. Do not reuse BTC thresholds for ETH or vice versa.

## 5. Validation and test alert rates

| Split | Symbol | Rule | Isolation Forest | MiniBatch K-Means |
|---|---|---:|---:|---:|
| Validation | BTCUSDT | 1.2901% | 0.4085% | 0.5746% |
| Validation | ETHUSDT | 1.6047% | 0.4224% | 0.7205% |
| Test | BTCUSDT | 1.2026% | 0.5011% | 0.9844% |
| Test | ETHUSDT | 1.3637% | 0.5188% | 1.1087% |

### Interpretation

- Isolation Forest test alert rates are close to the nominal 0.5% calibration tail.
- MiniBatch K-Means produces higher test alert rates than its calibration target would suggest.
- The rule baseline produces more alerts than Isolation Forest.
- A lower alert rate is not evidence of higher accuracy or better anomaly detection.

## 6. Score-distribution and drift observations

Test score distributions show:

| Symbol | Score | Test p99 | Test p99.5 | Test p99.9 |
|---|---|---:|---:|---:|
| BTCUSDT | Isolation Forest | 0.598724 | 0.625895 | 0.753926 |
| BTCUSDT | K-Means distance | 2.822867 | 3.495373 | 19.032441 |
| ETHUSDT | Isolation Forest | 0.599761 | 0.627171 | 0.760802 |
| ETHUSDT | K-Means distance | 2.918839 | 3.628399 | 21.531608 |

The K-Means test distribution has a heavier upper tail relative to its calibrated threshold. This is consistent with the higher test alert rates and should be treated as a score-distribution/temporal-drift concern. Keep the existing test set untouched; do not tune thresholds against it.

## 7. Model overlap

Test-set Jaccard similarities:

| Comparison | BTCUSDT | ETHUSDT |
|---|---:|---:|
| Rule vs Isolation Forest | 27.90% | 27.49% |
| Rule vs K-Means | 19.47% | 19.20% |
| Isolation Forest vs K-Means | 39.40% | 34.49% |

Isolation Forest and K-Means have the strongest pairwise overlap, but agreement is still far from complete. The detectors are complementary, not interchangeable.

A consensus count can be retained as a triage feature. It must not be interpreted as a calibrated probability of an anomaly.

## 8. Event case studies

Two manually selected January BTCUSDT events were found in the prepared dataset and flagged by the rule baseline, Isolation Forest and K-Means:

- **2026-01-24 13:59 UTC:** negative log return of approximately -0.1884%, base volume 46.29176 BTC, 4,853 trades, taker-buy ratio approximately 0.1245.
- **2026-01-11 08:56 UTC:** positive log return of approximately +0.1055%, base volume 43.68349 BTC, 4,136 trades, taker-buy ratio approximately 0.8180.

These events are useful retrospective case studies. Both fall inside the chronological training period. Their ±5-minute neighbourhoods were excluded from model fitting and threshold calibration, but the events are **not independent held-out test examples**. Do not use them as proof of test-set generalization.

## 9. Z-score stability

Earlier diagnostics identified very large return Z-scores, particularly for BTC 5-minute and 15-minute windows, alongside observations where the rolling return standard deviation was at or below the configured floor.

Recorded low-standard-deviation counts:

| Symbol | Return Z-score 5m | Return Z-score 15m | Return Z-score 60m |
|---|---:|---:|---:|
| BTCUSDT | 2,514 | 271 | 4 |
| ETHUSDT | 0 | 0 | 0 |

The absence of low-standard-deviation rows for ETH does not by itself establish that its extreme Z-scores are benign. Audit the rolling standard deviation, floor application, window alignment, warm-up handling and extreme observations for both symbols.

Do not silently rewrite the original Silver features. Preserve them and create a versioned corrected feature set only after the calculation is verified. Before operational use, confirm whether the unstable return Z-score columns were included in the model feature vector; if they were, run a controlled ablation and compare the results.

## 10. Metrics and claims

The project has no labelled anomaly ground truth. Therefore, do not report accuracy, precision, recall, F1-score or ROC-AUC as if they had been measured.

The current evidence supports reporting:

- alert counts and rates;
- score distributions and calibration thresholds;
- chronological validation/test behaviour;
- model overlap;
- manually inspected event case studies;
- data-quality and feature-stability diagnostics.

## 11. Phase status

### Phase 4 — Anomaly detection preparation

**Execution completed; final closure conditional.**

- Extreme event verification: executed.
- Engineered Z-score diagnostics: executed; stability issues remain.
- Threshold sensitivity: executed.
- Detection dataset preparation: executed.
- Remaining: resolve/mitigate unstable return Z-scores and document the final feature policy.

### Phase 5 — Machine Learning and evaluation

**Training and evaluation executed; final closure conditional.**

- Rule baseline: executed.
- Isolation Forest: executed.
- MiniBatch K-Means: executed.
- Chronological validation/test: executed.
- Threshold calibration and sensitivity: executed.
- Model overlap and event case studies: executed.
- Remaining: investigate K-Means score drift, reconcile the 122-row prepared/scored difference, complete limitations documentation and preserve reproducible run metadata.

## 12. Recommended next actions

1. Reconcile 1,051,200 engineered rows against 1,051,078 prepared/scored rows.
2. Audit the return Z-score formula and standard-deviation floor, especially BTC 5m/15m.
3. Inspect the exact Phase 5 model feature list; run an ablation if unstable return Z-scores were included.
4. Investigate K-Means score drift without changing thresholds based on the test set.
5. Review a stratified sample of top-ranked test anomalies against raw candles.
6. Freeze and version the final policy, code, model artifacts and reports.
7. Only then close Phases 4 and 5 and begin the real-time ingestion/detection phase.

**Final conclusion:** the project has a functioning historical unsupervised anomaly-detection experiment with three complementary detectors. It is not yet a ground-truth-validated production detector.
