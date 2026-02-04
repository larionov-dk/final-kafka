#!/bin/bash
# Скрипт запуска аналитической системы

echo "Starting analytics pipeline..."

# 1. Ожидаем запуск всех сервисов
echo "Waiting for services to be ready..."
sleep 30

# 2. Запускаем Spark job
echo "Running Spark analytics job..."
docker exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    /opt/bitnami/spark/apps/analytics.py

# 3. Проверяем результаты в HDFS
echo "Checking HDFS results..."
docker exec hadoop-namenode hdfs dfs -ls /analytics/category_stats

echo "Analytics pipeline completed!"