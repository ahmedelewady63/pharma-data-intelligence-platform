param(
    [string]$RxNormDir = ".\data\staging",
    [int]$Limit = 100,
    [switch]$SkipKafkaStart
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    $python = Join-Path $repoRoot ".venv\Scripts\python.exe"
    if (-not (Test-Path $python)) {
        throw "Python environment not found at $python. Create .venv and install project requirements first."
    }
    if (-not (Get-Command java -ErrorAction SilentlyContinue)) {
        throw "Java was not found. Install Java 17, reopen PowerShell, then run this script again."
    }
    if (-not (Test-Path ".env")) {
        Copy-Item ".env.example" ".env"
        throw "Created .env from .env.example. Add SQLSERVER_CONNECTION_STRING, then run again."
    }

    $envLines = Get-Content ".env"
    $databaseUrl = ($envLines | Where-Object { $_ -match '^\s*DATABASE_URL\s*=' } | Select-Object -First 1) -replace '^\s*DATABASE_URL\s*=\s*', ''
    $sqlConnection = ($envLines | Where-Object { $_ -match '^\s*SQLSERVER_CONNECTION_STRING\s*=' } | Select-Object -First 1) -replace '^\s*SQLSERVER_CONNECTION_STRING\s*=\s*', ''
    if (([string]$databaseUrl).Trim() -or -not ([string]$sqlConnection).Trim() -or $sqlConnection -match '<[^>]+>') {
        throw "Keep DATABASE_URL blank and set SQLSERVER_CONNECTION_STRING in .env. Use SQL Login or Trusted_Connection=yes; the value is not displayed."
    }

    $rxPath = (Resolve-Path $RxNormDir -ErrorAction Stop).Path
    foreach ($file in @("stg_rxnorm_concept.parquet", "stg_rxnorm_relation.parquet")) {
        if (-not (Test-Path (Join-Path $rxPath $file))) {
            throw "Required RxNorm staging file is missing: $(Join-Path $rxPath $file)"
        }
    }

    & $python -c "import pyspark, pyarrow, rapidfuzz; print('Spark and integration dependencies are installed.')"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Installing project and streaming requirements..."
        & $python -m pip install -r requirements-dev.txt -r requirements/streaming.txt
        if ($LASTEXITCODE -ne 0) { throw "Dependency installation failed." }
    }
    if ($sqlConnection -match '(?i)(Trusted_Connection|Integrated\s*Security)\s*=\s*(yes|true|sspi)') {
        & $python -c "import pyodbc; print('Windows SQL authentication dependency is installed.')"
    } else {
        & $python -c "import pymssql; print('SQL Login dependency is installed.')"
    }
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Installing the configured SQL Server connector..."
        & $python -m pip install -r requirements/streaming.txt
        if ($LASTEXITCODE -ne 0) { throw "SQL Server connector installation failed." }
    }

    if (-not $SkipKafkaStart) {
        docker compose -f kafka/docker-compose.yml up -d
        if ($LASTEXITCODE -ne 0) { throw "Kafka did not start. Check Docker Desktop and port 19092." }
    }

    & $python -m kafka.cli produce --mode staging --staging-dir .\data\staging --limit $Limit --bootstrap localhost:19092
    if ($LASTEXITCODE -ne 0) { throw "Could not publish staging records to Kafka." }

    & $python -m streaming.pipeline --source kafka --bootstrap-servers localhost:19092 --topic pharma.drug.events.v1 --dlq-topic pharma.drug.events.dlq.v1 --components real --rxnorm-dir $rxPath --checkpoint-dir .\data\checkpoints\streaming-kafka --once
    if ($LASTEXITCODE -ne 0) { throw "Spark streaming run failed. Review the error above." }

    & $python scripts/verify_m5_sqlserver.py
    if ($LASTEXITCODE -ne 0) { throw "SQL Server tables could not be verified." }
}
finally {
    Pop-Location
}
