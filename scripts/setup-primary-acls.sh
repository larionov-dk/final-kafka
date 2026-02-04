#!/bin/bash

echo "Setting up ACL for Primary Cluster..."

# Создаем файл конфигурации для подключения
cat > /tmp/client-ssl.properties << EOF
security.protocol=SSL
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password=changeit
ssl.keystore.location=/etc/kafka/secrets/client.keystore.jks
ssl.keystore.password=changeit
ssl.key.password=changeit
ssl.endpoint.identification.algorithm=
EOF

# Для каждого брокера в primary кластере
for broker in kafka-primary-1 kafka-primary-2 kafka-primary-3; do
  echo "Setting ACL for $broker"
  
  docker exec $broker kafka-acls --bootstrap-server kafka-primary-1:9092 \
    --command-config /etc/kafka/secrets/client-ssl.properties \
    --add --allow-principal User:${broker#kafka-} --operation All --topic '*' --cluster
done

# Для клиентов
docker exec kafka-primary-1 kafka-acls --bootstrap-server kafka-primary-1:9092 \
  --command-config /etc/kafka/secrets/client-ssl.properties \
  --add --allow-principal User:client --operation Read --operation Write --topic '*' --group '*'

# Для MirrorMaker
docker exec kafka-primary-1 kafka-acls --bootstrap-server kafka-primary-1:9092 \
  --command-config /etc/kafka/secrets/client-ssl.properties \
  --add --allow-principal User:kafka-mirrormaker --operation Read --operation Write --topic '*' --group '*'

echo "Primary Cluster ACL setup complete!"