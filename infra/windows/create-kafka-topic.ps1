$ErrorActionPreference = 'Stop'
$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
docker compose -f (Join-Path $ProjectRoot 'infra\kafka.compose.yml') exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic tracking-events --partitions 4 --replication-factor 1
if ($LASTEXITCODE -ne 0) { throw 'Không tạo được topic tracking-events.' }
