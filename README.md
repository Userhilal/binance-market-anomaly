# Binance Market Monitoring

Plateforme Big Data pour BTCUSDT et ETHUSDT : transactions Binance réelles, traitement Spark/Delta, détection d’anomalies et prévision distincte de la volatilité à cinq minutes.

```text
Binance Vision → 12 mois de bougies → qualité/indicateurs → historique Delta
Binance Spot WebSocket → Python → Kafka → Bronze Delta → Silver Delta → Gold 1 minute
Historique Delta + Gold streaming → Gold unifié avec provenance
Gold → Isolation Forest / MiniBatch K-Means / règles → alertes Delta et Kafka
Gold historique → Random Forest Spark MLlib → prévision à +5 min → suivi
```

- [Prise en main et limites de validation](docs/delivery/README_FR.md)
- [Streaming, récupération et vérification](README_PHASE6_COMPLETE.md)
- [Dashboard et métriques Grafana](monitoring/README.md)
- [Critères d’acceptation](docs/delivery/acceptance.md)

Une alerte décrit une anomalie observée. Le Random Forest estime une volatilité future élevée : ses probabilités ne sont pas calibrées. Les rejeux sont identifiés comme historiques et aucune donnée de marché inventée n’est utilisée.

# Historical anomaly detection (Phases 4–5)

The historical unsupervised anomaly-detection experiment covers BTCUSDT and ETHUSDT one-minute candles from December 2025 through November 2026.

Three approaches were evaluated:

- Transparent rolling-Z-score composite rule baseline (threshold 4 as the provisional comparison setting).
- Per-symbol Isolation Forest (0.995 calibration quantile).
- Per-symbol MiniBatch K-Means distance scoring (0.995 calibration quantile).

Isolation Forest is the primary candidate, MiniBatch K-Means is complementary, and the rule baseline is retained for interpretability. This is a provisional model-selection conclusion based on alert rates, score distributions, overlap and retrospective case studies—not proof of predictive accuracy.

There is no labelled anomaly ground truth, so accuracy, precision, recall, F1 and ROC-AUC are not reported. The January event case studies are within the training period and are not independent held-out test examples.

### Open validation items

- Audit unstable return Z-scores, particularly BTC 5m and 15m.
- Investigate MiniBatch K-Means score-distribution drift.
- Explain the difference between 1,051,200 engineered rows and 1,051,078 prepared/scored rows.
- Review top-ranked test anomalies against raw candles.

See `docs/anomaly_detection/FINAL_PHASE4_PHASE5_ASSESSMENT.md` and `docs/anomaly_detection/limitations_and_risks.md` for the complete assessment.
