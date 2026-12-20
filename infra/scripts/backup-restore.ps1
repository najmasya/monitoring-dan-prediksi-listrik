<#
.SYNOPSIS
  Backup, Restore, and Restart-Recovery Verification Script (F-17).
.DESCRIPTION
  Membuat backup terstruktur (PostgreSQL dumps, MinIO buckets, Kafka offsets, manifest SHA-256)
  dan melakukan restore + verifikasi checksum before-after untuk stack single-node.
.EXAMPLE
  .\infra\scripts\backup-restore.ps1 -Action backup
  .\infra\scripts\backup-restore.ps1 -Action restore -BackupDir .\backups\20261219-163000
  .\infra\scripts\backup-restore.ps1 -Action verify-restart -Service consumer
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("backup", "restore", "verify-restart")]
    [string]$Action,

    [string]$ComposeFile = "deploy/single-node/docker-compose.yml",
    [string]$EnvFile = ".env",
    [string]$BackupRoot = "backups",
    [string]$BackupDir = "",
    [string]$Service = "consumer"
)

$ErrorActionPreference = "Stop"

function Read-DotEnv {
    param([string]$Path)
    $vars = @{}
    if (-not (Test-Path $Path)) {
        throw "File .env tidak ditemukan di $Path"
    }
    foreach ($line in Get-Content $Path) {
        $trimmed = $line.Trim()
        if (-not $trimmed -or $trimmed.StartsWith("#")) { continue }
        $idx = $trimmed.IndexOf("=")
        if ($idx -lt 1) { continue }
        $k = $trimmed.Substring(0, $idx).Trim()
        $v = $trimmed.Substring($idx + 1).Trim()
        $vars[$k] = $v
    }
    return $vars
}

function Invoke-Compose {
    param([string[]]$ArgsList)
    & docker compose --env-file $EnvFile -f $ComposeFile @ArgsList
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose gagal: $($ArgsList -join ' ')"
    }
}

$envVars = Read-DotEnv -Path $EnvFile

$servingDb = if ($envVars["SERVING_DB_NAME"]) { $envVars["SERVING_DB_NAME"] } else { "serving" }
$servingUser = if ($envVars["SERVING_DB_ADMIN_USER"]) { $envVars["SERVING_DB_ADMIN_USER"] } else { "postgres" }
$airflowDb = if ($envVars["AIRFLOW_DB_NAME"]) { $envVars["AIRFLOW_DB_NAME"] } else { "airflow" }
$airflowUser = if ($envVars["AIRFLOW_DB_USER"]) { $envVars["AIRFLOW_DB_USER"] } else { "airflow" }
$mlflowDb = if ($envVars["MLFLOW_DB_NAME"]) { $envVars["MLFLOW_DB_NAME"] } else { "mlflow" }
$mlflowUser = if ($envVars["MLFLOW_DB_USER"]) { $envVars["MLFLOW_DB_USER"] } else { "mlflow" }
$consumerGroup = if ($envVars["KAFKA_CONSUMER_GROUP"]) { $envVars["KAFKA_CONSUMER_GROUP"] } else { "grid-consumer" }

if ($Action -eq "backup") {
    $stamp = Get-Date -Format "yyyyMMdd-HHmmss"
    $targetDir = if ($BackupDir) { $BackupDir } else { Join-Path $BackupRoot $stamp }
    New-Item -ItemType Directory -Force -Path $targetDir | Out-Null
    $minioDir = Join-Path $targetDir "minio"
    New-Item -ItemType Directory -Force -Path $minioDir | Out-Null

    Write-Host "[1/4] Dumping PostgreSQL databases ke $targetDir..."
    & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-serving pg_dump -U $servingUser -d $servingDb --clean --if-exists | Set-Content -Encoding UTF8 (Join-Path $targetDir "postgres-serving.sql")
    & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-airflow pg_dump -U $airflowUser -d $airflowDb --clean --if-exists | Set-Content -Encoding UTF8 (Join-Path $targetDir "postgres-airflow.sql")
    & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-mlflow pg_dump -U $mlflowUser -d $mlflowDb --clean --if-exists | Set-Content -Encoding UTF8 (Join-Path $targetDir "postgres-mlflow.sql")

    Write-Host "[2/4] Menyimpan Kafka consumer offsets ($consumerGroup)..."
    & docker compose --env-file $EnvFile -f $ComposeFile exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group $consumerGroup --describe | Set-Content -Encoding UTF8 (Join-Path $targetDir "kafka-offsets.txt")

    Write-Host "[3/4] Mirroring MinIO buckets (lake, mlflow-artifacts, dq-reports, quarantine)..."
    $netName = & docker compose --env-file $EnvFile -f $ComposeFile ps -q minio | ForEach-Object { docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' $_ } | Select-Object -First 1
    $absMinioDir = (Resolve-Path $minioDir).Path
    $minioUser = $envVars["MINIO_ROOT_USER"]
    $minioPass = $envVars["MINIO_ROOT_PASSWORD"]
    foreach ($bucket in @("lake", "mlflow-artifacts", "dq-reports", "quarantine")) {
        $bDir = Join-Path $absMinioDir $bucket
        New-Item -ItemType Directory -Force -Path $bDir | Out-Null
        & docker run --rm --network $netName -v "${bDir}:/backup" --entrypoint sh docker.io/pgsty/mc:RELEASE.2026-11-12T00-00-00Z -c "mc alias set local http://minio:9000 '$minioUser' '$minioPass' >/dev/null && mc mirror --overwrite local/$bucket /backup >/dev/null || true"
    }

    Write-Host "[4/4] Membuat manifest.json dengan SHA-256 checksums..."
    $files = Get-ChildItem -Path $targetDir -Recurse -File | Where-Object { $_.Name -ne "manifest.json" }
    $entries = foreach ($f in $files) {
        $hash = (Get-FileHash -Path $f.FullName -Algorithm SHA256).Hash
        [ordered]@{
            path = $f.FullName.Substring((Resolve-Path $targetDir).Path.Length + 1).Replace("\", "/")
            size_bytes = $f.Length
            sha256 = $hash
        }
    }
    $servingCounts = & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-serving psql -U $servingUser -d $servingDb -t -A -c "SELECT 'fact_prediction=' || count(*) FROM stream.fact_prediction UNION ALL SELECT 'demand_hourly=' || count(*) FROM serving.demand_hourly UNION ALL SELECT 'lineage=' || count(*) FROM meta.lineage;"
    $manifest = [ordered]@{
        created_at_utc = (Get-Date).ToUniversalTime().ToString("o")
        compose_file = $ComposeFile
        serving_row_counts_before = ($servingCounts -split "`n" | Where-Object { $_.Trim() -ne "" })
        files = $entries
    }
    $manifest | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 (Join-Path $targetDir "manifest.json")
    Write-Host "Backup selesai: $targetDir"
}
elseif ($Action -eq "restore") {
    if (-not $BackupDir -or -not (Test-Path $BackupDir)) {
        throw "Harap tentukan -BackupDir yang valid."
    }
    Write-Host "[1/3] Memverifikasi checksum backup sebelum restore..."
    $manifestPath = Join-Path $BackupDir "manifest.json"
    if (-not (Test-Path $manifestPath)) {
        throw "manifest.json tidak ditemukan di $BackupDir"
    }
    $manifest = Get-Content $manifestPath -Raw | ConvertFrom-Json
    foreach ($item in $manifest.files) {
        $fp = Join-Path $BackupDir $item.path
        $actual = (Get-FileHash -Path $fp -Algorithm SHA256).Hash
        if ($actual -ne $item.sha256) {
            throw "Checksum mismatch untuk $($item.path)! Expected $($item.sha256), got $actual"
        }
    }
    Write-Host "Semua checksum valid ($($manifest.files.Count) file)."

    Write-Host "[2/3] Restore PostgreSQL databases..."
    Get-Content (Join-Path $BackupDir "postgres-serving.sql") -Raw | & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-serving psql -U $servingUser -d $servingDb
    Get-Content (Join-Path $BackupDir "postgres-airflow.sql") -Raw | & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-airflow psql -U $airflowUser -d $airflowDb
    Get-Content (Join-Path $BackupDir "postgres-mlflow.sql") -Raw | & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-mlflow psql -U $mlflowUser -d $mlflowDb

    Write-Host "[3/3] Verifikasi row counts setelah restore..."
    $afterCounts = & docker compose --env-file $EnvFile -f $ComposeFile exec -T postgres-serving psql -U $servingUser -d $servingDb -t -A -c "SELECT 'fact_prediction=' || count(*) FROM stream.fact_prediction UNION ALL SELECT 'demand_hourly=' || count(*) FROM serving.demand_hourly UNION ALL SELECT 'lineage=' || count(*) FROM meta.lineage;"
    Write-Host "Before: $($manifest.serving_row_counts_before -join ', ')"
    Write-Host "After : $(($afterCounts -split "`n" | Where-Object { $_.Trim() -ne '' }) -join ', ')"
    Write-Host "Restore selesai."
}
elseif ($Action -eq "verify-restart") {
    $t0 = (Get-Date).ToUniversalTime()
    Write-Host "[$($t0.ToString('o'))] Menghentikan sementara service '$Service'..."
    Invoke-Compose @("stop", $Service)
    Start-Sleep -Seconds 5
    $t1 = (Get-Date).ToUniversalTime()
    Write-Host "[$($t1.ToString('o'))] Menyalakan kembali service '$Service'..."
    Invoke-Compose @("start", $Service)
    $t2 = (Get-Date).ToUniversalTime()
    Write-Host "[$($t2.ToString('o'))] Status service '$Service':"
    Invoke-Compose @("ps", $Service)
    Write-Host "Durasi pemulihan: $([math]::Round(($t2 - $t0).TotalSeconds, 2)) detik."
}
