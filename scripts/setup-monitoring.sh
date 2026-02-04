#!/bin/bash

echo "Setting up Kafka monitoring..."

# Create directories
mkdir -p prometheus alertmanager grafana/{dashboards,datasources} data/{prometheus,alertmanager,grafana}

# Download JMX exporter
./scripts/download-jmx-exporter.sh

# Create config files (копируйте содержимое из шагов выше)
echo "Creating configuration files..."

# Start monitoring stack
docker-compose up -d prometheus alertmanager grafana node-exporter

echo "Waiting for services to start..."
sleep 30

echo "Monitoring stack started!"
echo "Access:"
echo "- Grafana: http://localhost:3000 (admin/admin)"
echo "- Prometheus: http://localhost:9090"
echo "- Alertmanager: http://localhost:9093"