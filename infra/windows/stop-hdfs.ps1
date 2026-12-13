$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$Runtime = if ($env:PROJECT16_HDFS_DATA_DIR) { $env:PROJECT16_HDFS_DATA_DIR } else { Join-Path $ProjectRoot 'runtime\hdfs' }
foreach ($Name in @('datanode','namenode')) {
  $PidFile = Join-Path $Runtime "$Name.pid"
  if (Test-Path -LiteralPath $PidFile) {
    $ProcessId = [int](Get-Content -LiteralPath $PidFile -Raw)
    if (Get-Process -Id $ProcessId -ErrorAction SilentlyContinue) {
      & taskkill.exe /PID $ProcessId /T /F | Out-Null
    }
    Remove-Item -LiteralPath $PidFile -Force
  }
}
