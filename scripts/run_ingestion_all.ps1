param(
    [Parameter(Mandatory = $true)]
    [string]$RawDir,

    [Parameter(Mandatory = $true)]
    [string]$FaersRawDir,

    [Parameter(Mandatory = $true)]
    [string]$StagingDir,

    [string]$Python = ".\.venv\Scripts\python.exe"
)

$ErrorActionPreference = "Stop"

foreach ($path in @($RawDir, $FaersRawDir)) {
    if (-not (Test-Path -LiteralPath $path -PathType Container)) {
        throw "Input directory not found: $path"
    }
}

if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) {
    throw "Python executable not found: $Python"
}

New-Item -ItemType Directory -Path $StagingDir -Force | Out-Null

foreach ($source in @("rxnorm", "ndc", "nadac", "egypt")) {
    & $Python -m ingestion.run --source $source --raw-dir $RawDir --staging-dir $StagingDir
    if ($LASTEXITCODE -ne 0) {
        throw "Ingestion failed for source: $source (exit code $LASTEXITCODE)"
    }
}

& $Python -m ingestion.run --source faers --raw-dir $FaersRawDir --staging-dir $StagingDir
if ($LASTEXITCODE -ne 0) {
    throw "Ingestion failed for source: faers (exit code $LASTEXITCODE)"
}

Write-Host "All ingestion sources completed. Staging output: $StagingDir"
