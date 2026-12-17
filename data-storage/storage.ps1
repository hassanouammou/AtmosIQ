param(
    [ValidateSet('start', 'build', 'prepare', 'import', 'process', 'results', 'kafka', 'kafka-results', 'test', 'stop')]
    [string]$Action = 'results',
    [ValidateRange(0, 2147483647)]
    [int]$MaxRows = 1000,
    [ValidateRange(1, 10000)]
    [int]$Rate = 100
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$composeFile = Join-Path $PSScriptRoot 'docker-compose.yml'
$kafkaComposeFile = Join-Path $PSScriptRoot 'docker-compose.kafka.yml'
$resultsDirectory = Join-Path $PSScriptRoot 'results'

function Invoke-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed (exit code $LASTEXITCODE)."
    }
}

switch ($Action) {
    'start' {
        Invoke-Docker compose -f $composeFile up -d
    }
    'build' {
        Invoke-Docker compose -f $composeFile build
    }
    'prepare' {
        & python (Join-Path $PSScriptRoot 'jobs/prepare_dataset.py')
        if ($LASTEXITCODE -ne 0) { throw 'Dataset decompression failed.' }
    }
    'import' {
        Invoke-Docker exec atmos-spark python3 /opt/atmosiq/data-storage/jobs/import_dataset.py
    }
    'process' {
        Invoke-Docker exec atmos-spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 3g /opt/atmosiq/data-storage/jobs/process_dataset.py
        New-Item -ItemType Directory -Force -Path $resultsDirectory | Out-Null
        foreach ($fileName in @('station_statistics.csv', 'processing_report.json')) {
            Invoke-Docker cp "atmos-spark:/tmp/atmosiq-intel-results/$fileName" (Join-Path $resultsDirectory $fileName)
        }
    }
    { $_ -in 'results', 'kafka-results' } {
        if ($Action -eq 'kafka-results') { $resultsDirectory = Join-Path $resultsDirectory 'kafka' }
        $report = Get-Content -LiteralPath (Join-Path $resultsDirectory 'processing_report.json') -Raw | ConvertFrom-Json
        $executionTime = ([DateTimeOffset]$report.executed_at).ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss 'UTC'")
        Write-Host "Intel Berkeley - last verified run: $executionTime"
        if ($report.replay_id) { Write-Host "MQTT -> Kafka -> Bronze | replay: $($report.replay_id)" }
        Write-Host "Bronze: $($report.bronze_read_measurements) | Silver: $($report.silver_stored_measurements) | Gold: $($report.gold_stations) identifiers"
        Import-Csv -LiteralPath (Join-Path $resultsDirectory 'station_statistics.csv') | Format-Table -AutoSize
    }
    'kafka' {
        & python (Join-Path $PSScriptRoot 'jobs/prepare_dataset.py')
        if ($LASTEXITCODE -ne 0) { throw 'Dataset decompression failed.' }
        $composeArguments = @('compose', '-f', $composeFile, '-f', $kafkaComposeFile, '--profile', 'ingestion')
        Invoke-Docker @composeArguments build storage-init consumer replay bridge
        Invoke-Docker @composeArguments up -d minio storage-init spark kafka kafka-init mosquitto bridge consumer
        $replayId = 'intel-' + [Guid]::NewGuid().ToString('N')
        Invoke-Docker @composeArguments run --rm replay --run-id $replayId --max-rows $MaxRows --rate $Rate
        Invoke-Docker exec atmos-spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 3g /opt/atmosiq/data-storage/jobs/process_dataset.py --replay-id $replayId --output-dir /tmp/atmosiq-kafka-results
        $kafkaResults = Join-Path $resultsDirectory 'kafka'
        New-Item -ItemType Directory -Force -Path $kafkaResults | Out-Null
        foreach ($fileName in @('station_statistics.csv', 'processing_report.json')) {
            Invoke-Docker cp "atmos-spark:/tmp/atmosiq-kafka-results/$fileName" (Join-Path $kafkaResults $fileName)
        }
        Write-Host "Verified MQTT/Kafka replay: $replayId"
        Write-Host 'View results: .\data-storage\storage.ps1 kafka-results'
    }
    'test' {
        Invoke-Docker compose -f $composeFile -f $kafkaComposeFile --profile ingestion run --rm --no-deps -v "${projectRoot}:/opt/atmosiq:ro" storage-init python -m unittest discover -s /opt/atmosiq/data-storage/tests -p 'test_*.py' -v
    }
    'stop' {
        Invoke-Docker compose -f $composeFile -f $kafkaComposeFile --profile ingestion stop
    }
}
