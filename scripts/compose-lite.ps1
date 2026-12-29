$dc = @(
    "-f", "docker-compose.yml",
    "-f", "docker-compose.lite.yml"
)

$af = $dc + @("-f", "docker-compose.airflow-lite.yml")
$batch = $af + @("-f", "docker-compose.mlflow-lite.yml")
$stream = $dc + @("-f", "docker-compose.streaming-lite.yml")
$mon = $stream + @("-f", "docker-compose.monitoring-lite.yml")

$afmon = $batch + @(
    "-f", "docker-compose.monitoring-lite.yml",
    "-f", "docker-compose.airflow-monitoring.yml"
)

Write-Host "Configuration ITicket AI Lite : OK" -ForegroundColor Green
