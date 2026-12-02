param(
    [string]$DataDir = "",
    [string]$StagingSubdir = "staging",
    [switch]$SkipM5Extract
)

$ErrorActionPreference = "Stop"
$warehouseDir = Split-Path -Parent $PSScriptRoot
$repoRoot = Split-Path -Parent $warehouseDir

if (-not $DataDir) {
    $DataDir = Join-Path $repoRoot "data"
}
$DataDir = [System.IO.Path]::GetFullPath($DataDir)

$python = Join-Path $repoRoot ".venv\Scripts\python.exe"
$dbt = Join-Path $repoRoot ".venv\Scripts\dbt.exe"
if (-not (Test-Path -LiteralPath $python)) {
    throw "Project Python environment not found. Create .venv in the repo root and install warehouse\requirements.txt."
}
if (-not (Test-Path -LiteralPath $dbt)) {
    throw "dbt not found in the project environment. Run: .\.venv\Scripts\python.exe -m pip install -r .\warehouse\requirements.txt"
}

$env:DIR_DATA = $DataDir
New-Item -ItemType Directory -Force -Path (Join-Path $DataDir "warehouse") | Out-Null

Push-Location $warehouseDir
try {
    if (-not $SkipM5Extract) {
        $envFile = Join-Path $repoRoot ".env"
        & $python ".\scripts\extract_m5.py" --env-file $envFile
        if ($LASTEXITCODE -ne 0) {
            throw "Could not extract M5 tables. Check SQLSERVER_CONNECTION_STRING and SQL Server access."
        }
    }

    & $dbt build `
        --project-dir ".\dbt\pharma_dwh" `
        --profiles-dir ".\dbt\pharma_dwh" `
        --vars "staging_subdir: $StagingSubdir"
    if ($LASTEXITCODE -ne 0) {
        throw "dbt build failed. Review the dbt errors above."
    }
}
finally {
    Pop-Location
}

Write-Host "Warehouse build completed. DuckDB: $DataDir\warehouse\pharma.duckdb"
