#!/bin/bash

echo "Setting up ACL for Secondary Cluster..."

for broker in kafka-secondary-1 kafka-secondary-2 kafka-secondary-3; do
  echo "Setting ACL for $broker"
  
  docker exec $broker kafka-acls --bootstrap-server kafka-secondary-1:9092 \
    --command-config /etc/kafka/secrets/client-ssl.properties \
    --add --allow-principal User:${broker#kafka-} --operation All --topic '*' --cluster
done

# Для клиентов
docker exec kafka-secondary-1 kafka-acls --bootstrap-server kafka-secondary-1:9092 \
  --command-config /etc/kafka/secrets/client-ssl.properties \
  --add --allow-principal User:client --operation Read --operation Write --topic '*' --group '*'

# Для MirrorMaker
docker exec kafka-secondary-1 kafka-acls --bootstrap-server kafka-secondary-1:9092 \
  --command-config /etc/kafka/secrets/client-ssl.properties \
  --add --allow-principal User:kafka-mirrormaker --operation Read --operation Write --topic '*' --group '*'

echo "Secondary Cluster ACL setup complete!"