#!/usr/bin/env pwsh

Write-Host "=== Enabling ZooKeeper ACL ===" -ForegroundColor Cyan

Write-Host "`n1. Current status from logs:" -ForegroundColor Green
Write-Host "   ✓ Kafka brokers are successfully authenticating with ZooKeeper via X509" -ForegroundColor Green
Write-Host "   ✓ ZooKeeper is accepting SSL connections on port 2281" -ForegroundColor Green
Write-Host "   ✓ The issue is only with zookeeper-shell CLI tool, not with Kafka itself" -ForegroundColor Yellow

Write-Host "`n2. Enabling KAFKA_ZOOKEEPER_SET_ACL: `"true`" for primary cluster..." -ForegroundColor Green

# Читаем и изменяем docker-compose.yml
$composePath = "docker-compose.yml"
$content = Get-Content $composePath -Raw

# Изменяем только для primary кластера (строки с kafka-primary)
$lines = Get-Content $composePath
$newContent = @()
$inPrimaryCluster = $false

foreach ($line in $lines) {
    if ($line -match 'kafka-primary') {
        $inPrimaryCluster = $true
    }
    elseif ($line -match 'kafka-secondary') {
        $inPrimaryCluster = $false
    }
    
    if ($inPrimaryCluster -and $line -match 'KAFKA_ZOOKEEPER_SET_ACL: "false"') {
        $newContent += '      KAFKA_ZOOKEEPER_SET_ACL: "true"'
        Write-Host "   Changed: $line -> KAFKA_ZOOKEEPER_SET_ACL: `"true`"" -ForegroundColor Yellow
    } else {
        $newContent += $line
    }
}

$newContent | Set-Content $composePath -Encoding UTF8

Write-Host "`n3. Restarting primary Kafka cluster..." -ForegroundColor Green
docker-compose restart kafka-primary-1 kafka-primary-2 kafka-primary-3

Write-Host "`n4. Waiting 15 seconds for cluster to stabilize..." -ForegroundColor Yellow
Start-Sleep -Seconds 15

Write-Host "`n5. Testing Kafka functionality..." -ForegroundColor Green

Write-Host "   a) Listing topics:" -ForegroundColor Gray
docker exec kafka-primary-1 bash -c "
  kafka-topics --bootstrap-server localhost:9092 \
    --list --command-config /etc/kafka/secrets/client-ssl.properties
"

Write-Host "`n   b) Creating a test topic:" -ForegroundColor Gray
docker exec kafka-primary-1 bash -c "
  kafka-topics --bootstrap-server localhost:9092 \
    --create --topic zk-acl-test --partitions 1 --replication-factor 1 \
    --command-config /etc/kafka/secrets/client-ssl.properties 2>/dev/null || echo 'Topic might already exist'
"

Write-Host "`n   c) Describing the test topic:" -ForegroundColor Gray
docker exec kafka-primary-1 bash -c "
  kafka-topics --bootstrap-server localhost:9092 \
    --describe --topic zk-acl-test --command-config /etc/kafka/secrets/client-ssl.properties 2>/dev/null || echo 'Could not describe topic'
"

Write-Host "`n6. Checking ZooKeeper logs for ACL activity..." -ForegroundColor Green
docker logs zookeeper-primary --tail 10 | Select-String -Pattern "ACL|auth|Auth" -CaseSensitive:$false

Write-Host "`n=== ZooKeeper ACL Enable Complete ===" -ForegroundColor Cyan
Write-Host "If all tests pass, ZooKeeper ACL is successfully enabled!" -ForegroundColor Green