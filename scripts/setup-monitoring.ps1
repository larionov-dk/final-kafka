# PowerShell script to setup Kafka monitoring on Windows

Write-Host "Setting up Kafka monitoring for Windows..." -ForegroundColor Cyan

# Create directories
$directories = @(
    "prometheus",
    "alertmanager",
    "grafana\dashboards",
    "grafana\datasources",
    "data\prometheus",
    "data\alertmanager",
    "data\grafana"
)

foreach ($dir in $directories) {
    if (!(Test-Path $dir)) {
        New-Item -ItemType Directory -Force -Path $dir
        Write-Host "Created directory: $dir" -ForegroundColor Green
    }
}

# Download JMX exporter if not exists
$jmxAgentPath = "jmx-exporter\jmx_prometheus_javaagent-0.19.0.jar"
if (!(Test-Path $jmxAgentPath)) {
    Write-Host "JMX Exporter not found. Downloading..." -ForegroundColor Yellow
    # Create simple download script
    $downloadScript = @'
# Simple download script
$jmxAgentUrl = "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.19.0/jmx_prometheus_javaagent-0.19.0.jar"
$jmxConfigUrl = "https://raw.githubusercontent.com/prometheus/jmx_exporter/master/example_configs/kafka-2_0_0.yml"

New-Item -ItemType Directory -Force -Path "jmx-exporter"

Invoke-WebRequest -Uri $jmxAgentUrl -OutFile "jmx-exporter\jmx_prometheus_javaagent-0.19.0.jar"
Invoke-WebRequest -Uri $jmxConfigUrl -OutFile "jmx-exporter\kafka-jmx-config.yml"
'@
    
    Invoke-Expression $downloadScript
}

# Create Prometheus configuration
$prometheusConfig = @'
global:
  scrape_interval: 15s
  evaluation_interval: 15s

rule_files:
  - "alerts.yml"

alerting:
  alertmanagers:
    - static_configs:
        - targets:
          - alertmanager:9093

scrape_configs:
  # Kafka brokers JMX metrics
  - job_name: 'kafka-brokers-jmx'
    static_configs:
      - targets:
        - 'kafka-primary-1:9999'
        - 'kafka-primary-2:9999'
        - 'kafka-primary-3:9999'
        - 'kafka-secondary-1:9999'
        - 'kafka-secondary-2:9999'
        - 'kafka-secondary-3:9999'
    metrics_path: /metrics

  # ZooKeeper JMX metrics
  - job_name: 'zookeeper-jmx'
    static_configs:
      - targets:
        - 'zookeeper-primary:9999'
        - 'zookeeper-secondary:9999'
    metrics_path: /metrics

  # Node exporter (system metrics)
  - job_name: 'node-exporter'
    static_configs:
      - targets: ['node-exporter:9100']

  # Prometheus itself
  - job_name: 'prometheus'
    static_configs:
      - targets: ['localhost:9090']
'@

Set-Content -Path "prometheus\prometheus.yml" -Value $prometheusConfig
Write-Host "Created prometheus.yml" -ForegroundColor Green

# Create alerts configuration
$alertsConfig = @'
groups:
  - name: kafka_alerts
    rules:
      # Alert when a Kafka broker is down
      - alert: KafkaBrokerDown
        expr: up{job="kafka-brokers-jmx"} == 0
        for: 1m
        labels:
          severity: critical
          service: kafka
        annotations:
          summary: "Kafka broker {{ $labels.instance }} is down"
          description: "Kafka broker {{ $labels.instance }} has been down for more than 1 minute."

      # Alert when ZooKeeper is down
      - alert: ZooKeeperDown
        expr: up{job="zookeeper-jmx"} == 0
        for: 30s
        labels:
          severity: critical
          service: zookeeper
        annotations:
          summary: "ZooKeeper {{ $labels.instance }} is down"
          description: "ZooKeeper instance {{ $labels.instance }} has been down for more than 30 seconds."

      # Alert on under-replicated partitions
      - alert: KafkaUnderReplicatedPartitions
        expr: kafka_cluster_partition_underreplicated > 0
        for: 5m
        labels:
          severity: warning
          service: kafka
        annotations:
          summary: "Kafka has under-replicated partitions"
          description: "Cluster has {{ $value }} under-replicated partitions for more than 5 minutes."

      # Alert on low disk space
      - alert: KafkaLowDiskSpace
        expr: node_filesystem_avail_bytes{mountpoint="/var/lib/kafka/data"} / node_filesystem_size_bytes{mountpoint="/var/lib/kafka/data"} * 100 < 10
        for: 5m
        labels:
          severity: warning
          service: kafka
        annotations:
          summary: "Low disk space on Kafka broker"
          description: "Disk space is less than 10% on {{ $labels.instance }}"
'@

Set-Content -Path "prometheus\alerts.yml" -Value $alertsConfig
Write-Host "Created alerts.yml" -ForegroundColor Green

# Create Alertmanager configuration
$alertmanagerConfig = @'
global:
  # Configure your email settings here
  # smtp_smarthost: 'smtp.gmail.com:587'
  # smtp_from: 'alertmanager@yourdomain.com'
  # smtp_auth_username: 'your-email@gmail.com'
  # smtp_auth_password: 'your-app-password'

route:
  group_by: ['alertname', 'cluster', 'service']
  group_wait: 10s
  group_interval: 10s
  repeat_interval: 1h
  receiver: 'webhook-notifications'

receivers:
  - name: 'webhook-notifications'
    webhook_configs:
      - url: 'http://localhost:5000/webhook'
        send_resolved: true
'@

Set-Content -Path "alertmanager\alertmanager.yml" -Value $alertmanagerConfig
Write-Host "Created alertmanager.yml" -ForegroundColor Green

# Create Grafana datasource configuration
$grafanaDatasource = @'
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: true
'@

Set-Content -Path "grafana\datasources\prometheus.yml" -Value $grafanaDatasource
Write-Host "Created Grafana datasource config" -ForegroundColor Green

# Create Grafana dashboards configuration
$grafanaDashboards = @'
apiVersion: 1

providers:
  - name: 'default'
    orgId: 1
    folder: ''
    type: file
    disableDeletion: false
    editable: true
    options:
      path: /etc/grafana/provisioning/dashboards
'@

Set-Content -Path "grafana\dashboards\dashboards.yml" -Value $grafanaDashboards
Write-Host "Created Grafana dashboards config" -ForegroundColor Green

# Create JMX exporter config for Kafka
$jmxExporterConfig = @'
---
lowercaseOutputName: true
lowercaseOutputLabelNames: true
rules:
  # Special cases and specific patterns
  - pattern: kafka.server<type=(.+), name=(.+), clientId=(.+), topic=(.+), partition=(.+)><>Value
    name: kafka_server_$1_$2
    labels:
      clientId: "$3"
      topic: "$4"
      partition: "$5"
  - pattern: kafka.server<type=(.+), name=(.+), clientId=(.+), brokerHost=(.+), brokerPort=(.+)><>Value
    name: kafka_server_$1_$2
    labels:
      clientId: "$3"
      broker: "$4:$5"
  # Generic per-second counters
  - pattern: kafka.(\w+)<type=(.+), name=(.+)PerSec\w*><>Count
    name: kafka_$1_$2_$3_total
    type: COUNTER
  # Generic gauges
  - pattern: kafka.(\w+)<type=(.+), name=(.+)><>Value
    name: kafka_$1_$2_$3
  - pattern: kafka.(\w+)<type=(.+), name=(.+), (.+)=(.+)><>Value
    name: kafka_$1_$2_$3
    labels:
      "$4": "$5"
  # Zookeeper metrics
  - pattern: org.apache.ZooKeeperService<name0=ReplicatedServer_id(\d+)><>(\w+)
    name: zookeeper_$2
    labels:
      member_id: "$1"
'@

Set-Content -Path "config\jmx-exporter-config.yml" -Value $jmxExporterConfig
Write-Host "Created jmx-exporter-config.yml" -ForegroundColor Green

Write-Host "`nConfiguration files created successfully!" -ForegroundColor Green
Write-Host "`nTo start monitoring stack, run:" -ForegroundColor Yellow
Write-Host "  docker-compose up -d prometheus alertmanager grafana node-exporter" -ForegroundColor White
Write-Host "`nAccess URLs:" -ForegroundColor Cyan
Write-Host "  - Grafana: http://localhost:3000 (admin/admin)" -ForegroundColor White
Write-Host "  - Prometheus: http://localhost:9090" -ForegroundColor White
Write-Host "  - Alertmanager: http://localhost:9093" -ForegroundColor White

# Ask if user wants to start the services
$response = Read-Host "`nDo you want to start the monitoring services now? (y/n)"
if ($response -eq 'y' -or $response -eq 'Y') {
    Write-Host "Starting monitoring services..." -ForegroundColor Green
    docker-compose up -d prometheus alertmanager grafana node-exporter
    
    Write-Host "`nWaiting for services to start..." -ForegroundColor Yellow
    Start-Sleep -Seconds 30
    
    Write-Host "`nMonitoring stack started successfully!" -ForegroundColor Green
    Write-Host "`nNext steps:" -ForegroundColor Cyan
    Write-Host "1. Update your docker-compose.yml to include JMX exporter in Kafka services" -ForegroundColor White
    Write-Host "2. Restart Kafka services with: docker-compose restart kafka-primary-1 kafka-primary-2 kafka-primary-3" -ForegroundColor White
    Write-Host "3. Log into Grafana at http://localhost:3000" -ForegroundColor White
    Write-Host "4. Import Kafka dashboard or create your own" -ForegroundColor White
}