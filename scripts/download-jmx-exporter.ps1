# PowerShell script to download JMX Exporter for Windows

# Create directories if they don't exist
New-Item -ItemType Directory -Force -Path "jmx-exporter"

# Download JMX Prometheus Java Agent
$jmxAgentUrl = "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.19.0/jmx_prometheus_javaagent-0.19.0.jar"
$jmxAgentPath = "jmx-exporter\jmx_prometheus_javaagent-0.19.0.jar"

Write-Host "Downloading JMX Prometheus Java Agent..." -ForegroundColor Green
Invoke-WebRequest -Uri $jmxAgentUrl -OutFile $jmxAgentPath

# Download Kafka JMX configuration
$jmxConfigUrl = "https://raw.githubusercontent.com/prometheus/jmx_exporter/master/example_configs/kafka-2_0_0.yml"
$jmxConfigPath = "jmx-exporter\kafka-jmx-config.yml"

Write-Host "Downloading Kafka JMX configuration..." -ForegroundColor Green
Invoke-WebRequest -Uri $jmxConfigUrl -OutFile $jmxConfigPath

# Copy config to main config directory
Copy-Item -Path $jmxConfigPath -Destination "config\jmx-exporter-config.yml" -Force

Write-Host "JMX Exporter downloaded successfully!" -ForegroundColor Green
Write-Host "Files downloaded to:"
Write-Host "  - $jmxAgentPath"
Write-Host "  - $jmxConfigPath"