$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
. (Join-Path $PSScriptRoot 'resolve-short-path.ps1')

# Use installed tools from environment variables or discover commands already on PATH.
if (-not $env:HADOOP_HOME -or -not (Test-Path (Join-Path $env:HADOOP_HOME 'share\hadoop\common'))) {
  $HdfsCommand = Get-Command hdfs.cmd -ErrorAction SilentlyContinue
  if ($HdfsCommand) { $env:HADOOP_HOME = Split-Path (Split-Path $HdfsCommand.Source -Parent) -Parent }
}
if (-not $env:HADOOP_HOME -or -not (Test-Path (Join-Path $env:HADOOP_HOME 'share\hadoop\common'))) {
  throw 'Set HADOOP_HOME to a full Hadoop 3.3.6 distribution, or add hdfs.cmd to PATH.'
}
$env:HADOOP_HOME = Resolve-ShortPath $env:HADOOP_HOME
$env:PATH = "$(Join-Path $env:HADOOP_HOME 'bin');$env:PATH"

if (-not $env:JAVA_HOME -or -not (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) {
  $JavaCommand = Get-Command java.exe -ErrorAction SilentlyContinue
  if ($JavaCommand) { $env:JAVA_HOME = Split-Path (Split-Path $JavaCommand.Source -Parent) -Parent }
}
if (-not $env:JAVA_HOME -or -not (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) {
  throw 'Set JAVA_HOME to a Java 17 JDK, or add java.exe to PATH.'
}
$env:JAVA_HOME = Resolve-ShortPath $env:JAVA_HOME

$env:PYTHONPATH = Join-Path $ProjectRoot 'src'
$SparkHomeCandidate = Join-Path $ProjectRoot '.venv\Lib\site-packages\pyspark'
if (Test-Path -LiteralPath $SparkHomeCandidate) { $env:SPARK_HOME = Resolve-ShortPath $SparkHomeCandidate }
$PythonCandidate = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
if (Test-Path -LiteralPath $PythonCandidate) {
  $env:PYSPARK_PYTHON = Resolve-ShortPath $PythonCandidate
  $env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
}

$ProjectRuntime = Join-Path $ProjectRoot 'runtime'
$env:PROJECT16_HDFS_DATA_DIR = if ($env:PROJECT16_HDFS_DATA_DIR) {
  $env:PROJECT16_HDFS_DATA_DIR
} else {
  Join-Path $ProjectRuntime 'hdfs'
}
$env:HADOOP_LOG_DIR = if ($env:HADOOP_LOG_DIR) { $env:HADOOP_LOG_DIR } else { Join-Path $ProjectRuntime 'hadoop\logs' }
$SparkTemp = Join-Path ([System.IO.Path]::GetTempPath()) 'project16-spark'
New-Item -ItemType Directory -Force -Path $env:PROJECT16_HDFS_DATA_DIR,$env:HADOOP_LOG_DIR,$SparkTemp | Out-Null
$env:PROJECT16_HDFS_DATA_DIR = Resolve-ShortPath $env:PROJECT16_HDFS_DATA_DIR
$env:HADOOP_LOG_DIR = Resolve-ShortPath $env:HADOOP_LOG_DIR
$SparkTemp = Resolve-ShortPath $SparkTemp
$env:TEMP = $SparkTemp
$env:TMP = $SparkTemp

$env:HADOOP_CONF_DIR = Resolve-ShortPath (Join-Path $ProjectRoot 'infra\hadoop')
$env:HADOOP_HEAPSIZE = '512'
$env:HDFS_DEFAULT_FS = 'hdfs://localhost:9000'
$env:SPARK_MASTER_URL = 'spark://127.0.0.1:7077'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:SPARK_DRIVER_HOST = '127.0.0.1'
$env:SPARK_DRIVER_BIND_ADDRESS = '127.0.0.1'
$env:SPARK_CORES_MAX = '4'
$env:SPARK_EXECUTOR_CORES = '2'
$env:SPARK_EXECUTOR_MEMORY = '768m'
$env:SPARK_DRIVER_MEMORY = '1g'
$env:SPARK_SHUFFLE_PARTITIONS = '8'
$env:SPARK_VERSION = '3.5.3'
$env:SPARK_SCALA_VERSION = '2.12'
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
Write-Host "PROJECT_16 environment loaded (Hadoop=$env:HADOOP_HOME, Spark master=$env:SPARK_MASTER_URL)."
