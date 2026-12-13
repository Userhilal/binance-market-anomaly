# Limitations and Risks — Phase 4/5

## 1. No labelled ground truth

There are no confirmed anomaly labels for the historical dataset. Alert rates, detector overlap and event case studies are not substitutes for labelled evaluation. Do not claim accuracy, precision, recall, F1 or ROC-AUC.

**Mitigation:** maintain an analyst-reviewed event set with documented evidence and labelling criteria. Keep retrospective case studies separate from held-out test evaluation.

## 2. Return Z-score instability

BTC return Z-scores show many low-standard-deviation observations, especially at 5m and 15m, and extremely large positive/negative values. ETH also has extreme Z-score values despite zero rows being counted below the configured standard-deviation floor.

**Mitigation:** inspect rolling standard deviation, denominator floor, window alignment, warm-up periods, zero-return sequences and the exact rows producing extremes. Confirm whether these features entered the model feature vector; if so, perform a controlled ablation. Preserve the original Silver dataset.

## 3. K-Means score distribution drift

The test alert rates for MiniBatch K-Means are approximately 0.9844% for BTC and 1.1087% for ETH, above the nominal 0.5% tail implied by a 0.995 calibration quantile. Test upper-tail score quantiles also exceed calibrated thresholds.

**Mitigation:** monitor score distributions and alert rates on future chronological data. Investigate drift and retraining/calibration cadence using training/validation or future monitoring data. Do not tune against the existing test set.

## 4. Rule-baseline temporal variation

At threshold 4, training alert rates are approximately 2.6930% for BTC and 3.0355% for ETH, compared with validation rates of 1.2901% and 1.6047%, and test rates of 1.2026% and 1.3637%.

**Mitigation:** investigate split-specific feature distributions and alert composition. Describe the rule baseline as temporally variable until explained.

## 5. Prepared/scored row reconciliation

Feature engineering produced 1,051,200 rows, while the Phase 5 report records 1,051,078 prepared/scored rows, a difference of 122.

**Mitigation:** identify and report the exact filtering condition and affected timestamps/symbols. Do not assume the reason from the count alone.

## 6. Event case-study leakage/independence

The two manually selected January BTC events occur within the chronological training period. Their ±5-minute neighbourhoods were excluded from model fitting and calibration, but the events are not independent held-out test cases.

**Mitigation:** retain them as retrospective case studies only. Build independent future event cases for external validation.

## 7. Unsupervised score interpretation

An Isolation Forest score, K-Means distance, rule score or consensus count is not a probability that a market anomaly occurred.

**Mitigation:** present raw scores, detector flags, relevant market features and supporting candles. Treat consensus as a triage signal, not a confidence probability.

## 8. Limited asset and market coverage

The current experiment covers BTCUSDT and ETHUSDT spot one-minute candles over one historical year. Results do not automatically generalize to other assets, intervals, exchanges or market regimes.

**Mitigation:** expand only through separately versioned experiments and repeat chronological validation.

## 9. Not production-ready

This is a historical exploratory unsupervised study. Real-time ingestion, operational alert handling, monitoring, retraining policy, latency, failure recovery and independent labelled evaluation remain outside the demonstrated evidence.

**Mitigation:** complete Phase 4/5 remediation and documentation before treating Phase 6 as an operational deployment.
