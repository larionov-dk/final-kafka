#!/bin/bash

echo "=== Starting MirrorMaker 2 ==="

# Wait for Kafka clusters to be ready
echo "Waiting for Kafka clusters to be ready..."
sleep 45

# Export SSL settings
export KAFKA_OPTS="-Djava.security.auth.login.config=/dev/null"
export CLASSPATH=/etc/kafka/secrets

# Create Connect config with SSL
cat > /tmp/connect-distributed-ssl.properties << EOF
# Basic Connect configuration
bootstrap.servers=kafka-secondary-1:9092,kafka-secondary-2:9092,kafka-secondary-3:9092
group.id=mirror-maker-group

# REST API
rest.port=8083
rest.advertised.host.name=localhost
rest.advertised.port=8083

# Converter
key.converter=org.apache.kafka.connect.converters.ByteArrayConverter
value.converter=org.apache.kafka.connect.converters.ByteArrayConverter

# Offset storage
offset.storage.topic=mirrormaker-offsets
offset.storage.replication.factor=3
config.storage.topic=mirrormaker-configs
config.storage.replication.factor=3
status.storage.topic=mirrormaker-status
status.storage.replication.factor=3

# SSL Configuration
security.protocol=SSL
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password=changeit
ssl.keystore.location=/etc/kafka/secrets/kafka-mirrormaker.keystore.jks
ssl.keystore.password=changeit
ssl.key.password=changeit
ssl.endpoint.identification.algorithm=

# Producer/Consumer settings
producer.security.protocol=SSL
producer.ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
producer.ssl.truststore.password=changeit
producer.ssl.keystore.location=/etc/kafka/secrets/kafka-mirrormaker.keystore.jks
producer.ssl.keystore.password=changeit
producer.ssl.key.password=changeit
consumer.security.protocol=SSL
consumer.ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
consumer.ssl.truststore.password=changeit
consumer.ssl.keystore.location=/etc/kafka/secrets/kafka-mirrormaker.keystore.jks
consumer.ssl.keystore.password=changeit
consumer.ssl.key.password=changeit
EOF

# Start Kafka Connect in distributed mode with SSL
echo "Starting Kafka Connect in distributed mode with SSL..."
/usr/bin/connect-distributed /tmp/connect-distributed-ssl.properties &

# Wait for Connect to start
echo "Waiting for Connect to start..."
for i in {1..30}; do
    if curl -s http://localhost:8083/ > /dev/null; then
        echo "Kafka Connect is running"
        break
    fi
    echo "Waiting... ($i/30)"
    sleep 5
done

# Check if Connect is running
if curl -s http://localhost:8083/ > /dev/null; then
    echo "Kafka Connect is running"
    
    # Create MirrorMaker 2 connector via REST API
    echo "Creating MirrorMaker 2 connector..."
    
    # Полная конфигурация без использования jq
    CONNECTOR_CONFIG='{
  "name": "mirror-source-connector",
  "config": {
    "connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
    "tasks.max": "3",
    "source.cluster.alias": "primary",
    "target.cluster.alias": "secondary",
    "source.cluster.bootstrap.servers": "kafka-primary-1:9092,kafka-primary-2:9092,kafka-primary-3:9092",
    "target.cluster.bootstrap.servers": "kafka-secondary-1:9092,kafka-secondary-2:9092,kafka-secondary-3:9092",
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
    "groups": ".*",
    "replication.factor": "3",
    "offset-syncs.topic.replication.factor": "3",
    "checkpoints.topic.replication.factor": "3",
    "heartbeats.topic.replication.factor": "3",
    "sync.topic.acls.enabled": "false",
    "refresh.topics.enabled": "true",
    "refresh.topics.interval.seconds": "60",
    "refresh.groups.enabled": "true",
    "refresh.groups.interval.seconds": "60"
  }
}'
    
    # Send request to create connector
    response=$(curl -s -X POST \
        -H "Content-Type: application/json" \
        -d "$CONNECTOR_CONFIG" \
        http://localhost:8083/connectors)
    
    echo "Response from Connect API: $response"
    
    # Check if connector was created successfully
    if echo "$response" | grep -q "error_code"; then
        echo "ERROR: Failed to create connector"
        echo "Detailed error: $response"
        
        # Try alternative approach - check if config is different
        echo "Trying alternative configuration..."
        
        # Альтернативная конфигурация с минимальными параметрами
        curl -X POST http://localhost:8083/connectors \
             -H "Content-Type: application/json" \
             -d '{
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
            "topics": ".*"
          }
        }'
    else
        echo "MirrorMaker 2 connector created successfully"
    fi
    
    # Check connector status
    echo "Waiting 5 seconds for connector to initialize..."
    sleep 5
    
    echo "Checking connector status..."
    connector_status=$(curl -s http://localhost:8083/connectors/mirror-source-connector/status)
    
    # Простая проверка статуса без jq
    if echo "$connector_status" | grep -q '"connector":{"state":"RUNNING"'; then
        echo "SUCCESS: Connector is RUNNING"
    elif echo "$connector_status" | grep -q '"connector":{"state":"FAILED"'; then
        echo "ERROR: Connector is FAILED"
        echo "Status details: $connector_status"
    elif echo "$connector_status" | grep -q '"connector":{"state":"PAUSED"'; then
        echo "WARNING: Connector is PAUSED"
    else
        echo "Connector status: $connector_status"
    fi
    
    # Также проверим список коннекторов
    echo "List of all connectors:"
    curl -s http://localhost:8083/connectors
    
else
    echo "ERROR: Kafka Connect is not running after 150 seconds!"
    
    # Show debug info
    echo "=== Debug Information ==="
    echo "Processes:"
    ps aux | grep -E "(connect|java)"
    echo ""
    echo "Network ports:"
    netstat -tlnp 2>/dev/null || ss -tlnp
    echo ""
    echo "Checking if keystore exists:"
    ls -la /etc/kafka/secrets/kafka-mirrormaker.keystore.jks
    echo ""
    
    # Try standalone mode
    echo "Trying standalone mode as fallback..."
    
    cat > /tmp/mm2-connector.properties << EOF
name=mirror-source-connector
connector.class=org.apache.kafka.connect.mirror.MirrorSourceConnector
tasks.max=1
source.cluster.alias=primary
target.cluster.alias=secondary
source.cluster.bootstrap.servers=kafka-primary-1:9092,kafka-primary-2:9092,kafka-primary-3:9092
target.cluster.bootstrap.servers=kafka-secondary-1:9092,kafka-secondary-2:9092,kafka-secondary-3:9092
source.cluster.security.protocol=SSL
target.cluster.security.protocol=SSL
source.cluster.ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
source.cluster.ssl.truststore.password=changeit
source.cluster.ssl.keystore.location=/etc/kafka/secrets/kafka-mirrormaker.keystore.jks
source.cluster.ssl.keystore.password=changeit
source.cluster.ssl.key.password=changeit
target.cluster.ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
target.cluster.ssl.truststore.password=changeit
target.cluster.ssl.keystore.location=/etc/kafka/secrets/kafka-mirrormaker.keystore.jks
target.cluster.ssl.keystore.password=changeit
target.cluster.ssl.key.password=changeit
topics=.*
EOF
    
    cat > /tmp/connect-standalone.properties << EOF
bootstrap.servers=kafka-secondary-1:9092,kafka-secondary-2:9092,kafka-secondary-3:9092
key.converter=org.apache.kafka.connect.converters.ByteArrayConverter
value.converter=org.apache.kafka.connect.converters.ByteArrayConverter
offset.storage.file.filename=/tmp/connect.offsets
security.protocol=SSL
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password=changeit
ssl.keystore.location=/etc/kafka/secrets/kafka-mirrormaker.keystore.jks
ssl.keystore.password=changeit
ssl.key.password=changeit
ssl.endpoint.identification.algorithm=
EOF
    
    /usr/bin/connect-standalone \
        /tmp/connect-standalone.properties \
        /tmp/mm2-connector.properties
    
fi

echo "=== MirrorMaker 2 setup complete ==="
echo "Connect REST API available at: http://localhost:8083"
echo "You can check connector status with: curl http://localhost:8083/connectors/mirror-source-connector/status"

# Keep container running
tail -f /dev/null