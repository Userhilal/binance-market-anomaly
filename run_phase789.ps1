param(
    [ValidateSet("Converge","Train","RestoreModel","Refresh","Watch")] [string]$Step = "Refresh",
    [ValidateRange(15,3600)] [int]$PauseSeconds = 30
)
$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
try {
    $Spark = "/usr/local/spark/bin/spark-submit --master 'local[3]' --driver-memory 2g --packages 'io.delta:delta-spark_2.13:4.0.0' --conf 'spark.sql.session.timeZone=UTC' --conf 'spark.databricks.delta.snapshotPartitions=4' "
    $Root = "/home/jovyan/work"
    $HomeDelta = "/home/jovyan/lakehouse"
    $Historical = "$HomeDelta/silver/market_features"
    $Stream = "$HomeDelta/gold/binance_candles_1m_v3"
    $Unified = "$HomeDelta/gold/binance_unified_candles"
    $Audit = "$Root/monitoring/convergence-audit.json"
    $Metrics = "$Root/monitoring/forecast-metrics.json"
    $Model = "$HomeDelta/models/volatility-rf"
    $Holdout = "$HomeDelta/gold/binance_volatility_holdout"
    $Forecast = "$HomeDelta/gold/binance_volatility_forecast_live"
    $Converge = "$Spark $Root/analytics/lakehouse/04_publish_unified_candles.py --historical-path $Historical --stream-path $Stream --output-path $Unified --audit-json $Audit"
    $Train = "$Spark $Root/machine_learning/forecast/train.py --candles-path $Unified --model-path $Model --predictions-path $Holdout --report $Metrics"
    $Score = "$Spark $Root/machine_learning/forecast/score.py --candles-path $Stream --model-path $Model --metrics $Metrics --output-path $Forecast"
    $Export = "$Spark $Root/monitoring/export_snapshot.py --candles $Unified --scores $HomeDelta/gold/binance_anomaly_scores_v3 --alerts $HomeDelta/gold/binance_anomaly_alerts_v3 --holdout-predictions $Holdout --forward-predictions $Forecast --metrics $Metrics --convergence-audit $Audit --output $Root/monitoring/snapshot.json"
    $Refresh = "set -e; $Converge; if [ -f $Metrics ]; then $Score; fi; $Export"
    if ($Step -eq "Watch") {
        # A single sequential worker; do not run a manual Refresh in parallel.
        Write-Host "Grafana live refresh running. Press Ctrl+C to stop."
        while ($true) {
            docker compose exec -T spark bash -lc $Refresh
            if ($LASTEXITCODE -ne 0) { throw "Grafana live refresh failed; inspect Spark output." }
            Start-Sleep -Seconds $PauseSeconds
        }
    }
    $Command = switch ($Step) {
        "Converge" { $Converge }
        "Train" { $Train }
        "RestoreModel" {
            "set -e; test -d $Root/evidence/models/volatility-rf; test -s $Root/evidence/forecast-metrics.json; mkdir -p $HomeDelta/models; if [ ! -e $Model ]; then cp -a $Root/evidence/models/volatility-rf $Model; fi; if [ ! -e $Metrics ]; then cp $Root/evidence/forecast-metrics.json $Metrics; fi"
        }
        "Refresh" { $Refresh }
    }
    docker compose exec -T spark bash -lc $Command
    if ($LASTEXITCODE -ne 0) { throw "Binance data job failed: $Step" }
} finally {
    Pop-Location
}
