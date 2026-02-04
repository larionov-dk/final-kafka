#!/bin/bash

mkdir -p jmx-exporter
cd jmx-exporter

# Download JMX Prometheus Java Agent
wget https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.19.0/jmx_prometheus_javaagent-0.19.0.jar

# Download sample config
wget https://raw.githubusercontent.com/prometheus/jmx_exporter/master/example_configs/kafka-2_0_0.yml -O kafka-jmx-config.yml

echo "JMX Exporter downloaded successfully!"