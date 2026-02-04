#!/bin/bash

echo "Creating Kafka topics..."

TOPICS=(
    "shop.products.raw"
    "shop.products.filtered" 
    "client.requests.raw"
    "client.recommendations"
    "system.banned.products"
    "analytics.events"
    "connect-file-configs"
    "connect-file-offsets"
    "connect-file-statuses"
)

for TOPIC in "${TOPICS[@]}"; do
    echo "Creating topic: $TOPIC"
    docker exec kafka-primary-1 kafka-topics --create \
        --bootstrap-server kafka-primary-1:9092 \
        --topic $TOPIC \
        --partitions 3 \
        --replication-factor 3 \
        --if-not-exists \
        --command-config /etc/kafka/secrets/client-ssl.properties
done

echo "All topics created successfully!"