<#
.SYNOPSIS
  Backup, Restore, and Restart-Recovery Verification Script (F-17).
.DESCRIPTION
  Membuat backup terstruktur (PostgreSQL dumps, MinIO buckets, Kafka offsets, manifest SHA-256)
  dan melakukan restore + verifikasi checksum before-after untuk stack single-node.
.EXAMPLE
  .\infra\scripts\backup-restore.ps1 -Action backup
  .\infra\scripts\backup-restore.ps1 -Action restore -BackupDir .\backups\20261219-163000 -ConfirmRestore
  .\infra\scripts\backup-restore.ps1 -Action verify-restart -Service consumer
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("backup", "restore", "verify-restart")]
    [string]$Action,

    [string]$ComposeFile = "deploy/single-node/docker-compose.yml",
    [string]$EnvFile = ".env",
    [string]$ProjectName = "energy-intel-single-node",
    [string]$BackupRoot = "backups",
    [string]$BackupDir = "",
    [string]$Service = "consumer",
    [switch]$ConfirmRestore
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
    & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile @ArgsList
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose gagal: $($ArgsList -join ' ')"
    }
}

function Assert-NativeSuccess {
    param(
        [int]$ExitCode,
        [string]$Operation
    )
    if ($ExitCode -ne 0) {
        throw "$Operation gagal dengan exit code $ExitCode."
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
    foreach ($requiredService in @("postgres-serving", "postgres", "postgres-mlflow", "kafka", "minio")) {
        $containerId = & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile ps --status running -q $requiredService
        Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Pemeriksaan service '$requiredService'"
        if (-not $containerId) {
            throw "Service '$requiredService' tidak berjalan pada project '$ProjectName'."
        }
    }

    $stamp = Get-Date -Format "yyyyMMdd-HHmmss"
    $targetDir = if ($BackupDir) { $BackupDir } else { Join-Path $BackupRoot $stamp }
    New-Item -ItemType Directory -Force -Path $targetDir | Out-Null
    $minioDir = Join-Path $targetDir "minio"
    New-Item -ItemType Directory -Force -Path $minioDir | Out-Null

    Write-Host "[1/4] Dumping PostgreSQL databases ke $targetDir..."
    & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres-serving pg_dump -U $servingUser -d $servingDb --clean --if-exists | Set-Content -Encoding UTF8 (Join-Path $targetDir "postgres-serving.sql")
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Backup PostgreSQL serving"
    & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres pg_dump -U $airflowUser -d $airflowDb --clean --if-exists | Set-Content -Encoding UTF8 (Join-Path $targetDir "postgres-airflow.sql")
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Backup PostgreSQL Airflow"
    & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres-mlflow pg_dump -U $mlflowUser -d $mlflowDb --clean --if-exists | Set-Content -Encoding UTF8 (Join-Path $targetDir "postgres-mlflow.sql")
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Backup PostgreSQL MLflow"

    Write-Host "[2/4] Menyimpan Kafka consumer offsets ($consumerGroup)..."
    & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group $consumerGroup --describe | Set-Content -Encoding UTF8 (Join-Path $targetDir "kafka-offsets.txt")
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Backup Kafka consumer offsets"

    Write-Host "[3/4] Mirroring MinIO buckets (lake, mlflow-artifacts, dq-reports, quarantine)..."
    $minioContainerId = & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile ps -q minio
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Pencarian container MinIO"
    $netName = & docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' $minioContainerId
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Pencarian network MinIO"
    if (-not $netName) {
        throw "Network container MinIO tidak ditemukan."
    }
    $absMinioDir = (Resolve-Path $minioDir).Path
    $minioUser = $envVars["MINIO_ROOT_USER"]
    $minioPass = $envVars["MINIO_ROOT_PASSWORD"]
    foreach ($bucket in @("lake", "mlflow-artifacts", "dq-reports", "quarantine")) {
        $bDir = Join-Path $absMinioDir $bucket
        New-Item -ItemType Directory -Force -Path $bDir | Out-Null
        & docker run --rm --network $netName -v "${bDir}:/backup" --entrypoint sh docker.io/pgsty/mc:RELEASE.2026-11-12T00-00-00Z -c "mc alias set local http://minio:9000 '$minioUser' '$minioPass' >/dev/null && mc mirror --overwrite local/$bucket /backup >/dev/null"
        Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Backup bucket MinIO '$bucket'"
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
    $servingCounts = & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres-serving psql -U $servingUser -d $servingDb -t -A -c "SELECT 'fact_prediction=' || count(*) FROM stream.fact_prediction UNION ALL SELECT 'demand_hourly=' || count(*) FROM serving.demand_hourly UNION ALL SELECT 'lineage=' || count(*) FROM meta.lineage;"
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Pengambilan row count PostgreSQL serving"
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
    if (-not $ConfirmRestore) {
        throw "Restore bersifat destruktif. Jalankan kembali dengan -ConfirmRestore setelah service penulis dihentikan."
    }
    if (-not $BackupDir -or -not (Test-Path $BackupDir)) {
        throw "Harap tentukan -BackupDir yang valid."
    }

    $requiredFiles = @("postgres-serving.sql", "postgres-airflow.sql", "postgres-mlflow.sql", "manifest.json")
    $missingFiles = @($requiredFiles | Where-Object { -not (Test-Path -LiteralPath (Join-Path $BackupDir $_) -PathType Leaf) })
    if ($missingFiles.Count -gt 0) {
        throw "Backup tidak lengkap. File tidak ditemukan: $($missingFiles -join ', ')"
    }

    foreach ($requiredService in @("postgres-serving", "postgres", "postgres-mlflow")) {
        $containerId = & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile ps --status running -q $requiredService
        Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Pemeriksaan service '$requiredService'"
        if (-not $containerId) {
            throw "Service '$requiredService' tidak berjalan pada project '$ProjectName'."
        }
    }

    $writerServices = @(
        "producer", "consumer", "weather-stream", "batch-ingest",
        "airflow-webserver", "airflow-scheduler", "mlflow", "trainer",
        "inference-api", "serving-api", "dashboard"
    )
    $runningWriters = @()
    foreach ($writerService in $writerServices) {
        $containerId = & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile ps --status running -q $writerService
        Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Pemeriksaan service penulis '$writerService'"
        if ($containerId) {
            $runningWriters += $writerService
        }
    }
    if ($runningWriters.Count -gt 0) {
        throw "Hentikan service aplikasi sebelum restore: $($runningWriters -join ', ')"
    }

    Write-Host "[1/3] Memverifikasi checksum backup sebelum restore..."
    $manifestPath = Join-Path $BackupDir "manifest.json"
    $manifest = Get-Content $manifestPath -Raw | ConvertFrom-Json
    if (@($manifest.files).Count -eq 0) {
        throw "manifest.json tidak berisi daftar file backup."
    }
    foreach ($item in $manifest.files) {
        $fp = Join-Path $BackupDir $item.path
        if (-not (Test-Path -LiteralPath $fp -PathType Leaf)) {
            throw "File backup tidak ditemukan: $($item.path)"
        }
        $actual = (Get-FileHash -Path $fp -Algorithm SHA256).Hash
        if ($actual -ne $item.sha256) {
            throw "Checksum mismatch untuk $($item.path)! Expected $($item.sha256), got $actual"
        }
    }
    Write-Host "Semua checksum valid ($($manifest.files.Count) file)."

    Write-Host "[2/3] Restore PostgreSQL databases..."
    Get-Content (Join-Path $BackupDir "postgres-serving.sql") -Raw | & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres-serving psql -X -v ON_ERROR_STOP=1 --single-transaction -U $servingUser -d $servingDb
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Restore PostgreSQL serving"
    Get-Content (Join-Path $BackupDir "postgres-airflow.sql") -Raw | & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres psql -X -v ON_ERROR_STOP=1 --single-transaction -U $airflowUser -d $airflowDb
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Restore PostgreSQL Airflow"
    Get-Content (Join-Path $BackupDir "postgres-mlflow.sql") -Raw | & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres-mlflow psql -X -v ON_ERROR_STOP=1 --single-transaction -U $mlflowUser -d $mlflowDb
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Restore PostgreSQL MLflow"

    Write-Host "[3/3] Verifikasi row counts setelah restore..."
    $afterCounts = & docker compose --env-file $EnvFile -p $ProjectName -f $ComposeFile exec -T postgres-serving psql -U $servingUser -d $servingDb -t -A -c "SELECT 'fact_prediction=' || count(*) FROM stream.fact_prediction UNION ALL SELECT 'demand_hourly=' || count(*) FROM serving.demand_hourly UNION ALL SELECT 'lineage=' || count(*) FROM meta.lineage;"
    Assert-NativeSuccess -ExitCode $LASTEXITCODE -Operation "Verifikasi row count setelah restore"
    $beforeCountLines = @($manifest.serving_row_counts_before | ForEach-Object { $_.ToString().Trim() } | Where-Object { $_ })
    $afterCountLines = @($afterCounts -split "`n" | ForEach-Object { $_.Trim() } | Where-Object { $_ })
    if ($beforeCountLines.Count -eq 0) {
        throw "Manifest tidak berisi serving_row_counts_before yang valid."
    }
    Write-Host "Before: $($beforeCountLines -join ', ')"
    Write-Host "After : $($afterCountLines -join ', ')"
    if (@(Compare-Object -ReferenceObject $beforeCountLines -DifferenceObject $afterCountLines).Count -gt 0) {
        throw "Verifikasi row count gagal: nilai before dan after berbeda."
    }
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
