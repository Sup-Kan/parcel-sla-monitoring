param([int]$CoresPerWorker = 2, [int]$MemoryMbPerWorker = 768, [int]$Workers = 2)
$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
. (Join-Path $PSScriptRoot 'set-env.ps1')

$SparkHome = Resolve-ShortPath (Join-Path $ProjectRoot '.venv\Lib\site-packages\pyspark')
$Java = Join-Path $env:JAVA_HOME 'bin\java.exe'
if (-not (Test-Path -LiteralPath (Join-Path $SparkHome 'jars\spark-core_2.12-3.5.3.jar'))) { throw 'Install requirements.txt in .venv first; PySpark 3.5.3 is required.' }
if (-not (Test-Path -LiteralPath $Java)) { throw "Java executable not found under JAVA_HOME: $env:JAVA_HOME" }
$env:SPARK_HOME = $SparkHome
$env:SPARK_SCALA_VERSION = '2.12'
$Runtime = Join-Path $ProjectRoot 'runtime\spark'
New-Item -ItemType Directory -Force -Path (Join-Path $Runtime 'logs') | Out-Null
$WorkerRuntime = Join-Path $env:TEMP 'spark-workers'
New-Item -ItemType Directory -Force -Path $WorkerRuntime | Out-Null
$WorkerRuntime = Resolve-ShortPath $WorkerRuntime
$Classpath = Join-Path $SparkHome 'jars\*'
$MasterArgs = '-Xms256m -Xmx384m -cp "{0}" org.apache.spark.deploy.master.Master --host 127.0.0.1 --port 7077 --webui-port 8080' -f $Classpath
$Master = Start-Process -FilePath $Java -ArgumentList $MasterArgs -WorkingDirectory $ProjectRoot -WindowStyle Hidden -RedirectStandardOutput (Join-Path $Runtime 'logs\master.out.log') -RedirectStandardError (Join-Path $Runtime 'logs\master.err.log') -PassThru
Set-Content -LiteralPath (Join-Path $Runtime 'master.pid') -Value $Master.Id -Encoding ascii
Start-Sleep -Seconds 3
for ($Index = 1; $Index -le $Workers; $Index++) {
  $Name = "worker-$Index"
  $WorkerDir = Join-Path $WorkerRuntime $Name
  New-Item -ItemType Directory -Force -Path $WorkerDir | Out-Null
  $WorkerDir = Resolve-ShortPath $WorkerDir
  $WorkerArgs = "-Xms128m -Xmx256m -cp `"$Classpath`" org.apache.spark.deploy.worker.Worker --host 127.0.0.1 --port $([string](7078+$Index)) --webui-port $([string](8080+$Index)) --cores $CoresPerWorker --memory $($MemoryMbPerWorker)m --work-dir `"$WorkerDir`" spark://127.0.0.1:7077"
  $Worker = Start-Process -FilePath $Java -ArgumentList $WorkerArgs -WorkingDirectory $ProjectRoot -WindowStyle Hidden -RedirectStandardOutput (Join-Path $Runtime "logs\$Name.out.log") -RedirectStandardError (Join-Path $Runtime "logs\$Name.err.log") -PassThru
  Set-Content -LiteralPath (Join-Path $Runtime "$Name.pid") -Value $Worker.Id -Encoding ascii
}
$Deadline = (Get-Date).AddSeconds(20)
$AliveWorkers = 0
do {
  try {
    $MasterState = Invoke-RestMethod -Uri 'http://127.0.0.1:8080/json/' -TimeoutSec 2
    $AliveWorkers = @($MasterState.workers | Where-Object { $_.state -eq 'ALIVE' }).Count
  } catch {
    $AliveWorkers = 0
  }
  if ($AliveWorkers -ge $Workers) { break }
  Start-Sleep -Seconds 1
} while ((Get-Date) -lt $Deadline)
if ($AliveWorkers -lt $Workers) {
  throw "Spark Master only sees $AliveWorkers of $Workers workers. Check runtime\spark\logs\worker-*.err.log."
}
Write-Host "Spark standalone ready: $AliveWorkers workers x $CoresPerWorker cores x $MemoryMbPerWorker MB. Master UI: http://localhost:8080"
