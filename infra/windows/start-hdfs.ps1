param([switch]$Format)
$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
. (Join-Path $PSScriptRoot 'set-env.ps1')

$HadoopHome = $env:HADOOP_HOME
$HdfsCmd = Join-Path $HadoopHome 'bin\hdfs.cmd'
if (-not (Test-Path -LiteralPath $HdfsCmd)) { throw "HDFS command not found under HADOOP_HOME: $HadoopHome" }
$Runtime = $env:PROJECT16_HDFS_DATA_DIR
$LogDir = Join-Path $Runtime 'logs'
New-Item -ItemType Directory -Force -Path (Join-Path $Runtime 'nn'),(Join-Path $Runtime 'dn'),$LogDir | Out-Null

$NameVersion = Join-Path $Runtime 'nn\current\VERSION'
if ($Format) {
  if (Test-Path -LiteralPath $NameVersion) { throw 'NameNode is already formatted. Do not use -Format again unless you intentionally want a fresh HDFS.' }
  & $HdfsCmd namenode -format -nonInteractive
  if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $NameVersion)) { throw 'NameNode format failed.' }
} elseif (-not (Test-Path -LiteralPath $NameVersion)) {
  throw 'NameNode is not initialized. Run .\infra\windows\start-hdfs.ps1 -Format once for this data directory.'
}

foreach ($Name in @('namenode','datanode')) {
  $PidFile = Join-Path $Runtime "$Name.pid"
  if (Test-Path -LiteralPath $PidFile) {
    $PreviousId = [int](Get-Content -LiteralPath $PidFile -Raw)
    if (Get-Process -Id $PreviousId -ErrorAction SilentlyContinue) { continue }
    Remove-Item -LiteralPath $PidFile -Force
  }
  $OutLog = Join-Path $LogDir "$Name.out.log"
  $ErrLog = Join-Path $LogDir "$Name.err.log"
  $Process = Start-Process -FilePath $HdfsCmd -ArgumentList $Name -WorkingDirectory $HadoopHome -WindowStyle Hidden -RedirectStandardOutput $OutLog -RedirectStandardError $ErrLog -PassThru
  Set-Content -LiteralPath $PidFile -Value $Process.Id -Encoding ascii
  Start-Sleep -Seconds 4
  if (-not (Get-Process -Id $Process.Id -ErrorAction SilentlyContinue)) { throw "$Name exited early; check $ErrLog and $env:HADOOP_LOG_DIR." }
}
& $HdfsCmd dfs -mkdir -p /project16/raw /project16/clean /project16/serving /project16/stream/checkpoints /project16/stream/output
if ($LASTEXITCODE -ne 0) { throw 'Could not connect to HDFS; check NameNode and DataNode logs.' }
Write-Host 'HDFS is ready at hdfs://localhost:9000 (one NameNode and one DataNode).'
