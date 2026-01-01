# OTAP Platform - Windows PowerShell Startup Script
# Quick start script for Windows users

Write-Host "🚀 OTAP Platform - Windows Quick Start" -ForegroundColor Cyan
Write-Host "======================================" -ForegroundColor Cyan
Write-Host ""

# Check prerequisites
Write-Host "Checking prerequisites..." -ForegroundColor Yellow

# Check Docker
try {
    $dockerVersion = docker --version
    Write-Host "✅ Docker: $dockerVersion" -ForegroundColor Green
} catch {
    Write-Host "❌ Docker is required but not installed. Please install Docker Desktop." -ForegroundColor Red
    exit 1
}

# Check Docker Compose
try {
    $composeVersion = docker-compose --version
    Write-Host "✅ Docker Compose: $composeVersion" -ForegroundColor Green
} catch {
    Write-Host "❌ Docker Compose is required. Please install Docker Desktop." -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "Starting services..." -ForegroundColor Yellow

# Navigate to docker directory
$scriptPath = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location "$scriptPath\infra\docker"

# Start Docker Compose
docker-compose up -d

if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to start services" -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "⏳ Waiting for services to be ready..." -ForegroundColor Yellow
Write-Host "   This may take 60-90 seconds..." -ForegroundColor Gray

# Wait for services
Start-Sleep -Seconds 60

# Check Kafka
Write-Host ""
Write-Host "Checking Kafka..." -ForegroundColor Yellow
$kafkaReady = $false
for ($i = 1; $i -le 12; $i++) {
    try {
        $topics = docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 2>$null
        if ($LASTEXITCODE -eq 0) {
            $kafkaReady = $true
            Write-Host "✅ Kafka is ready" -ForegroundColor Green
            break
        }
    } catch {
        # Ignore error and retry
    }
    Write-Host "   Attempt $i/12..." -ForegroundColor Gray
    Start-Sleep -Seconds 5
}

if (-not $kafkaReady) {
    Write-Host "❌ Kafka failed to start. Check logs with: docker-compose logs kafka" -ForegroundColor Red
    exit 1
}

# Check PostgreSQL
Write-Host ""
Write-Host "Checking PostgreSQL..." -ForegroundColor Yellow
$pgReady = $false
for ($i = 1; $i -le 6; $i++) {
    try {
        docker exec postgres pg_isready -U otap 2>$null
        if ($LASTEXITCODE -eq 0) {
            $pgReady = $true
            Write-Host "✅ PostgreSQL is ready" -ForegroundColor Green
            break
        }
    } catch {
        # Ignore error and retry
    }
    Write-Host "   Attempt $i/6..." -ForegroundColor Gray
    Start-Sleep -Seconds 5
}

if (-not $pgReady) {
    Write-Host "⚠️  PostgreSQL may not be ready. Check logs with: docker-compose logs postgres" -ForegroundColor Yellow
}

# Create Kafka topics
Write-Host ""
Write-Host "Creating Kafka topics..." -ForegroundColor Yellow

$topics = @(
    @{name="raw-events"; partitions=6; retention="604800000"},
    @{name="enriched-events"; partitions=6; retention="604800000"},
    @{name="deduped-events"; partitions=6; retention="604800000"},
    @{name="device-metrics-1min"; partitions=6; retention="86400000"},
    @{name="anomalies"; partitions=3; retention="2592000000"},
    @{name="dlq-invalid-events"; partitions=3; retention="604800000"}
)

foreach ($topic in $topics) {
    docker exec kafka kafka-topics --create --if-not-exists `
      --bootstrap-server localhost:9092 `
      --topic $topic.name `
      --partitions $topic.partitions `
      --replication-factor 1 `
      --config retention.ms=$($topic.retention) 2>$null
}

# Create compacted topic for metadata
docker exec kafka kafka-topics --create --if-not-exists `
  --bootstrap-server localhost:9092 `
  --topic device-metadata `
  --partitions 3 `
  --replication-factor 1 `
  --config cleanup.policy=compact 2>$null

Write-Host "✅ Topics created" -ForegroundColor Green

# Deploy Debezium connector
Write-Host ""
Write-Host "Deploying Debezium CDC connector..." -ForegroundColor Yellow
Start-Sleep -Seconds 10

Set-Location $scriptPath

try {
    $connectorConfig = Get-Content "platform\kafka\debezium-postgres-connector.json" -Raw
    Invoke-RestMethod -Uri "http://localhost:8083/connectors" `
      -Method POST `
      -ContentType "application/json" `
      -Body $connectorConfig 2>$null | Out-Null
    Write-Host "✅ Debezium connector deployed" -ForegroundColor Green
} catch {
    Write-Host "⚠️  Connector may already exist or Connect not ready yet" -ForegroundColor Yellow
    Write-Host "   Check status: Invoke-RestMethod http://localhost:8083/connectors" -ForegroundColor Gray
}

# Success message
Write-Host ""
Write-Host "=====================================" -ForegroundColor Green
Write-Host "✅ OTAP Platform is ready!" -ForegroundColor Green
Write-Host "=====================================" -ForegroundColor Green
Write-Host ""

Write-Host "📊 Access the following UIs:" -ForegroundColor Cyan
Write-Host "  - Kafka UI:        http://localhost:8080" -ForegroundColor White
Write-Host "  - MinIO Console:   http://localhost:9001 (admin/password)" -ForegroundColor White
Write-Host "  - Grafana:         http://localhost:3000 (admin/admin)" -ForegroundColor White
Write-Host "  - Prometheus:      http://localhost:9090" -ForegroundColor White
Write-Host "  - Jaeger:          http://localhost:16686" -ForegroundColor White
Write-Host "  - Superset:        http://localhost:8088 (admin/admin)" -ForegroundColor White
Write-Host ""

Write-Host "🔧 Next steps:" -ForegroundColor Cyan
Write-Host "  1. Start the producer:" -ForegroundColor White
Write-Host "     cd apps\producer" -ForegroundColor Gray
Write-Host "     pip install -r requirements.txt" -ForegroundColor Gray
Write-Host "     python producer.py" -ForegroundColor Gray
Write-Host ""
Write-Host "  2. View events in Kafka UI: http://localhost:8080" -ForegroundColor White
Write-Host ""
Write-Host "  3. Check WINDOWS-QUICKSTART.md for detailed testing" -ForegroundColor White
Write-Host ""

Write-Host "To stop: docker-compose -f infra\docker\docker-compose.yml down" -ForegroundColor Yellow
Write-Host ""
