$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Runtime = Join-Path $ProjectRoot 'runtime\spark'
foreach ($Name in @('worker-2','worker-1','master')) {
  $PidFile = Join-Path $Runtime "$Name.pid"
  if (Test-Path -LiteralPath $PidFile) {
    $ProcessId = [int](Get-Content -LiteralPath $PidFile -Raw)
    Stop-Process -Id $ProcessId -ErrorAction SilentlyContinue
    Remove-Item -LiteralPath $PidFile -Force
  }
}
