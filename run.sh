#!/bin/bash

# Создание необходимых топиков
echo "Создание топиков Kafka..."
docker exec kafka-primary-1 kafka-topics --create \
  --bootstrap-server kafka-primary-1:9092 \
  --topic shop.products.raw \
  --partitions 3 \
  --replication-factor 3 \
  --command-config /etc/kafka/secrets/client-ssl.properties

docker exec kafka-primary-1 kafka-topics --create \
  --bootstrap-server kafka-primary-1:9092 \
  --topic shop.products.filtered \
  --partitions 3 \
  --replication-factor 3 \
  --command-config /etc/kafka/secrets/client-ssl.properties

docker exec kafka-primary-1 kafka-topics --create \
  --bootstrap-server kafka-primary-1:9092 \
  --topic client.requests.raw \
  --partitions 3 \
  --replication-factor 3 \
  --command-config /etc/kafka/secrets/client-ssl.properties

docker exec kafka-primary-1 kafka-topics --create \
  --bootstrap-server kafka-primary-1:9092 \
  --topic client.recommendations \
  --partitions 3 \
  --replication-factor 3 \
  --command-config /etc/kafka/secrets/client-ssl.properties

docker exec kafka-primary-1 kafka-topics --create \
  --bootstrap-server kafka-primary-1:9092 \
  --topic system.banned.products \
  --partitions 1 \
  --replication-factor 3 \
  --command-config /etc/kafka/secrets/client-ssl.properties

# Запуск всех сервисов
echo "Запуск всех сервисов..."
docker-compose up -d

echo "Система запущена!"
echo "Доступные интерфейсы:"
echo "- Kafka UI: http://localhost:8081"
echo "- Kibana: http://localhost:5601"
echo "- PGAdmin: http://localhost:5050"
echo ""
echo "Для использования CLIENT API:"
echo "docker exec -it client-api python main.py --help"