[CmdletBinding()]
param(
    [string]$OutputRoot,
    [int]$Seed = 42,
    [string]$Python,
    [switch]$Benchmark,
    [switch]$BenchmarkOnly,
    [int]$Reps = 3,
    [string]$BenchmarkMaster = "local[4]"
)

$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Push-Location $repoRoot
try {
    if ([string]::IsNullOrWhiteSpace($OutputRoot)) {
        $OutputRoot = "data\scales_sml_run1"
    }
    if ([IO.Path]::IsPathRooted($OutputRoot)) {
        throw "OutputRoot must be a relative path inside the repository."
    }
    $root = [IO.Path]::GetFullPath((Join-Path $repoRoot $OutputRoot))
    $repoPrefix = $repoRoot.TrimEnd("\") + "\"
    if (-not $root.StartsWith($repoPrefix, [StringComparison]::OrdinalIgnoreCase)) {
        throw "OutputRoot must resolve inside the repository."
    }
    if ($Benchmark -and $Reps -lt 3) {
        throw "Benchmark requires at least 3 repetitions."
    }
    if ($BenchmarkOnly -and $Reps -lt 3) {
        throw "Benchmark requires at least 3 repetitions."
    }
    if ($Benchmark -and $BenchmarkOnly) {
        throw "Use either -Benchmark (generate, audit, then benchmark) or -BenchmarkOnly (reuse existing S/M/L data)."
    }

    if ([string]::IsNullOrWhiteSpace($Python)) {
        $venvPython = Join-Path $repoRoot ".venv\Scripts\python.exe"
        $Python = if (Test-Path -LiteralPath $venvPython) { $venvPython } else { "python" }
    }
    if ($BenchmarkOnly) {
        if (-not (Test-Path -LiteralPath $root -PathType Container)) {
            throw "BenchmarkOnly requires an existing OutputRoot containing S/M/L data: $root"
        }
        foreach ($scale in @("S", "M", "L")) {
            foreach ($name in @("hub.parquet", "parcel.parquet", "tracking.parquet", "generation_manifest.json")) {
                if (-not (Test-Path -LiteralPath (Join-Path (Join-Path $root $scale) $name) -PathType Leaf)) {
                    throw "Missing $name for scale $scale under $root."
                }
            }
        }
    }
    else {
        if (Test-Path -LiteralPath $root) {
            if (@(Get-ChildItem -LiteralPath $root -Force).Count -gt 0) {
                throw "OutputRoot is not empty: $root. Choose a new folder to avoid overwriting existing data."
            }
        }
        else {
            New-Item -ItemType Directory -Path $root | Out-Null
        }

        foreach ($scale in @("S", "M", "L")) {
            $scaleDir = Join-Path $root $scale
            Write-Host "Generating scale $scale into $scaleDir"
            & $Python -X utf8 "src\generate_logistics_data.py" --scale $scale --seed $Seed --out-dir $scaleDir
            if ($LASTEXITCODE -ne 0) {
                throw "Generator failed for scale $scale (exit code $LASTEXITCODE)."
            }

            $manifest = Join-Path $scaleDir "generation_manifest.json"
            if (-not (Test-Path -LiteralPath $manifest)) {
                throw "Generator did not create the expected manifest: $manifest"
            }

            $auditDir = Join-Path (Join-Path $root "audit") $scale
            Write-Host "Auditing scale $scale into $auditDir"
            $auditArgs = @("-X", "utf8", "src\audit_dataset.py", "--data-dir", $scaleDir, "--output-dir", $auditDir, "--config", "configs\audit_config.json")
            & $Python @auditArgs
            if ($LASTEXITCODE -ne 0) {
                throw "Audit failed for scale $scale (exit code $LASTEXITCODE)."
            }
        }
    }

    if ($Benchmark -or $BenchmarkOnly) {
        $benchmarkDir = Join-Path $root "benchmark_out"
        Write-Host "Running local Parquet batch benchmark for S/M/L ($Reps repetitions)"
        $benchmarkArgs = @("-X", "utf8", "src\benchmark_batch.py", "--data-root", $root, "--out", $benchmarkDir, "--sizes", "S", "M", "L", "--reps", "$Reps", "--master", $BenchmarkMaster)
        & $Python @benchmarkArgs
        if ($LASTEXITCODE -ne 0) {
            throw "Batch benchmark failed (exit code $LASTEXITCODE)."
        }
    }

    Write-Host ""
    if ($BenchmarkOnly) {
        Write-Host "S/M/L batch benchmark completed."
    }
    else {
        Write-Host "S/M/L generation and audits completed."
    }
    Write-Host "Output root: $root"
    if ($Benchmark -or $BenchmarkOnly) {
        Write-Host "Benchmark reports: $(Join-Path $root 'benchmark_out')"
        Write-Host "Benchmark uses local Parquet; it does not measure HDFS performance."
    }
}
finally {
    Pop-Location
}
