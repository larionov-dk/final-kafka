# Direct curl commands for PowerShell

# 1. Check if Connect is running
curl http://localhost:8083/

# 2. List existing connectors
curl http://localhost:8083/connectors

# 3. Delete connector if exists
curl -X DELETE http://localhost:8083/connectors/mirror-source-connector

# 4. Create connector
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
    "topics": ".*"
  }
}'

curl -X POST http://localhost:8083/connectors `
  -H "Content-Type: application/json" `
  -d $config

# 5. Check status
curl http://localhost:8083/connectors/mirror-source-connector/status