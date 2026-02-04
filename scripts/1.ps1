# create-connector-simple.ps1
Write-Host "Creating MirrorMaker 2 connector..."

# Create config JSON
$config = '{
  "name": "mirror-source-connector",
  "config": {
    "connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
    "tasks.max": "1",
    "source.cluster.alias": "primary",
    "target.cluster.alias": "secondary",
    "source.cluster.bootstrap.servers": "kafka-primary-1:9092",
    "target.cluster.bootstrap.servers": "kafka-secondary-1:9092",
    "source.cluster.security.protocol": "SSL",
    "target.cluster.security.protocol": "SSL",
    "source.cluster.ssl.truststore.location": "/etc/kafka/secrets/kafka.truststore.jks",
    "source.cluster.ssl.truststore.password": "changeit",
    "source.cluster.ssl.keystore.location": "/etc/kafka/secrets/kafka-mirrormaker.keystore.jks",
    "source.cluster.ssl.keystore.password": "changeit",
    "source.cluster.ssl.key.password": "changeit",
    "target.cluster.ssl.truststore.location": "/etc/kafka/secrets/kafka.truststore.jks",
    "target.cluster.ssl.truststore.password": "changeit",
    "target.cluster.ssl.keystore.location": "/etc/kafka/secrets/kafka-mirrormaker.keystore.jks",
    "target.cluster.ssl.keystore.password": "changeit",
    "target.cluster.ssl.key.password": "changeit",
    "topics": ".*",
    "groups": ".*"
  }
}'

# Save to file
$config | Out-File -FilePath "connector-config.json" -Encoding UTF8
Write-Host "Config saved to connector-config.json"

# Check if Connect is running
Write-Host "Checking Kafka Connect..."
try {
    $test = Invoke-WebRequest -Uri "http://localhost:8080/" -TimeoutSec 5
    Write-Host "Kafka Connect is running"
} catch {
    Write-Host "ERROR: Kafka Connect not available at http://localhost:8080/"
    exit 1
}

# Create connector
Write-Host "Creating connector..."
$result = Invoke-RestMethod -Uri "http://localhost:8080/connectors" `
    -Method Post `
    -ContentType "application/json" `
    -Body $config

Write-Host "Result:"
$result | Format-List

# Wait and check status
Start-Sleep -Seconds 2
Write-Host "`nChecking status..."
$status = Invoke-RestMethod -Uri "http://localhost:8080/connectors/mirror-source-connector/status"
Write-Host "Status: $($status.connector.state)"