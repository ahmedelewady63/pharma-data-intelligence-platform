param(
    [string]$RepoRoot = 'D:\pharma-data-intelligence-platform',
    [switch]$Preview
)

$expectedRoot = 'D:\pharma-data-intelligence-platform'
$resolvedRoot = [System.IO.Path]::GetFullPath((Resolve-Path -LiteralPath $RepoRoot).Path)
if ($resolvedRoot.TrimEnd('\') -ine $expectedRoot.TrimEnd('\')) {
    throw "Refusing cleanup: expected '$expectedRoot', got '$resolvedRoot'."
}

$files = @(
    'airflow_real_integration.zip',
    'airflow_real_integration_v2.zip',
    'airflow_real_integration_v3.zip',
    'airflow_real_integration_v4.zip',
    'airflow_real_integration_v5.zip',
    'airflow_real_integration_v6.zip',
    'airflow_real_integration_v7.zip',
    'conflict_status_contract_update.zip',
    'contract_test_fix.zip',
    'dbt_faers_memory_fix.zip',
    'dbt_quality_fix.zip',
    'faers_drug_names_uppercase.zip',
    'ingredient_split_fix.zip',
    'member4_kafka_handoff.zip',
    'member4_kafka_handoff_v4.zip',
    'member6_test114_performance_fix.zip',
    'member6_test114_performance_fix_v2.zip',
    'pharma_m5_final_integration.zip',
    'warehouse_sqlserver_load_integration.zip',
    'check_golden.py',
    'draft.py',
    'golden_set_auto_draft.csv',
    'README.txt'
)
$directories = @('_conflict_update', '_ingredient_fix', '_m3_update', '_test_fix')

foreach ($relative in $files + $directories) {
    $target = [System.IO.Path]::GetFullPath((Join-Path $resolvedRoot $relative))
    $prefix = $resolvedRoot.TrimEnd('\') + '\'
    if (-not $target.StartsWith($prefix, [System.StringComparison]::OrdinalIgnoreCase)) {
        throw "Refusing out-of-project target: $target"
    }
    if (-not (Test-Path -LiteralPath $target)) { continue }

    $item = Get-Item -LiteralPath $target -Force
    if ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
        throw "Refusing to remove a link: $target"
    }
    if ($Preview) {
        "Would remove $target"
    } else {
        Remove-Item -LiteralPath $target -Recurse -Force
        "Removed $target"
    }
}

if ($Preview) { 'Preview only; nothing was removed.' }
else { 'Cleanup complete. Raw/staging/processed data, .env, .venv, and source handoff archives were preserved.' }
