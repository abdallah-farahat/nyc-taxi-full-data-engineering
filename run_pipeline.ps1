<#
Runs the WHOLE pipeline with ONE command and prints the time of every step.

  .\run_pipeline.ps1                 run every step (loaded data is skipped: all layers are incremental)
  .\run_pipeline.ps1 -Reset          WIPE the lakehouse, watermarks and Kafka topics first (clean test)
  .\run_pipeline.ps1 -Start 9        continue from step 9 after a failure
  .\run_pipeline.ps1 -FullDbt        also run the dbt tests on the 83-million-row fact (5 to 15 minutes)
#>
param(
    [switch]$Reset,
    [switch]$FullDbt,
    [int]$Start = 1
)

$ErrorActionPreference = "Continue"
$kafka = "/opt/kafka/bin/kafka-topics.sh"
$bootstrap = "kafka:9092"
$timings = @()

function Load-DotEnv {
    # dbt runs on the host, so it needs the SQL Server user and password in this session
    Get-Content .env | Where-Object { $_ -match '^\s*[^#\s].*=' } | ForEach-Object {
        $k, $v = $_ -split '=', 2
        [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim(), 'Process')
    }
}

function Run-Step([int]$Number, [string]$Name, [scriptblock]$Action) {
    if ($Number -lt $Start) { Write-Host "Skipping step $Number ($Name)"; return }
    Write-Host "`n=== STEP $Number : $Name ===" -ForegroundColor Cyan
    $global:LASTEXITCODE = 0
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    & $Action
    if ($LASTEXITCODE -ne 0) {
        throw "STEP $Number FAILED: $Name (exit code $LASTEXITCODE). Fix it, then run: .\run_pipeline.ps1 -Start $Number"
    }
    $watch.Stop()
    $script:timings += [pscustomobject]@{ Step = "$Number  $Name"; Minutes = [math]::Round($watch.Elapsed.TotalMinutes, 1) }
}

if ($Reset) {
    Write-Host "RESET: wiping lakehouse, watermarks and Kafka topics" -ForegroundColor Yellow
    docker compose up -d kafka api
    Start-Sleep -Seconds 20
    foreach ($topic in "taxi.yellow.trips", "taxi.green.trips") {
        docker compose exec kafka $kafka --bootstrap-server $bootstrap --delete --if-exists --topic $topic
    }
    docker compose run --rm -e CONFIRM_RESET=yes spark python -u src/jobs/reset_pipeline.py
    if ($LASTEXITCODE -ne 0) { throw "RESET FAILED" }
    Start-Sleep -Seconds 10
}

Run-Step 1 "Start Kafka and API, create topics" {
    docker compose up -d kafka api
    Start-Sleep -Seconds 20
    docker compose exec kafka $kafka --bootstrap-server $bootstrap --create --if-not-exists --topic taxi.yellow.trips --partitions 3 --replication-factor 1
    docker compose exec kafka $kafka --bootstrap-server $bootstrap --create --if-not-exists --topic taxi.green.trips --partitions 1 --replication-factor 1
}
Run-Step 2  "Bronze batch: files and Gate 1"      { docker compose run --rm spark python -u src/jobs/bronze_batch.py }
Run-Step 3  "Producer: REST API to Kafka"         { docker compose run --rm spark python -u src/streaming/producer.py }
Run-Step 4  "Streaming into Bronze (Gate 1)"      { docker compose run --rm spark python -u src/jobs/stream_bronze.py --once }
Run-Step 5  "Bronze check"                        { docker compose run --rm spark python -u src/jobs/check_pipeline.py }
Run-Step 6  "Silver: Gate 2"                      { docker compose run --rm spark python -u src/jobs/silver_batch.py }
Run-Step 7  "Gold: Gate 3, star schema"           { docker compose run --rm spark python -u src/jobs/gold_batch.py }
Run-Step 8  "Sync dimensions and aggregates"      { docker compose run --rm spark python -u src/jobs/sync_gold_to_sqlserver.py }
Run-Step 9  "Sync trip-level fact"                { docker compose run --rm spark python -u src/jobs/sync_fact_to_sqlserver.py }
Run-Step 10 "dbt: build marts"                    { Load-DotEnv; dbt run --project-dir dbt --profiles-dir dbt }
Run-Step 11 "dbt: data tests"                     {
    Load-DotEnv
    dbt test --project-dir dbt --profiles-dir dbt --exclude source:gold.fact_trips
    if ($LASTEXITCODE -eq 0 -and $FullDbt) { dbt test --project-dir dbt --profiles-dir dbt --select source:gold.fact_trips }
}
Run-Step 12 "Verify all layers"                   { docker compose run --rm spark python -u src/jobs/verify_all.py }

Write-Host "`n=== TIMINGS ===" -ForegroundColor Green
$timings | Format-Table -AutoSize
$total = ($timings | Measure-Object Minutes -Sum).Sum
Write-Host "Total: $total minutes"
New-Item -ItemType Directory -Force docs | Out-Null
($timings | Format-Table -AutoSize | Out-String) + "Total: $total minutes" | Set-Content docs\performance_full_run.txt