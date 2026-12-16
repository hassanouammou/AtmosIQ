param(
    [ValidateSet('start', 'build', 'prepare', 'import', 'process', 'results', 'test', 'stop')]
    [string]$Action = 'results'
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$composeFile = Join-Path $PSScriptRoot 'docker-compose.yml'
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
    'results' {
        $report = Get-Content -LiteralPath (Join-Path $resultsDirectory 'processing_report.json') -Raw | ConvertFrom-Json
        $executionTime = ([DateTimeOffset]$report.executed_at).ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss 'UTC'")
        Write-Host "Intel Berkeley - last verified run: $executionTime"
        Write-Host "Bronze: $($report.bronze_read_measurements) | Silver: $($report.silver_stored_measurements) | Gold: $($report.gold_stations) identifiers"
        Import-Csv -LiteralPath (Join-Path $resultsDirectory 'station_statistics.csv') | Format-Table -AutoSize
    }
    'test' {
        Invoke-Docker compose -f $composeFile run --rm --no-deps -v "${projectRoot}:/opt/atmosiq:ro" storage-init python -m unittest discover -s /opt/atmosiq/data-storage/tests -p test_kafka_to_bronze.py -v
    }
    'stop' {
        Invoke-Docker compose -f $composeFile --profile ingestion stop
    }
}
