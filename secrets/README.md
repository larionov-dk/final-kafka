# SSL Certificates for Kafka Multi-Cluster

## Certificates generated:
1. Root CA (ca.crt, ca.key)
2. Truststore: kafka.truststore.jks (password: changeit)
3. Keystores for each service:
   - zookeeper-1.keystore.jks
   - zookeeper-2.keystore.jks
   - kafka-primary-1.keystore.jks
   - kafka-primary-2.keystore.jks
   - kafka-primary-3.keystore.jks
   - kafka-secondary-1.keystore.jks
   - kafka-secondary-2.keystore.jks
   - kafka-secondary-3.keystore.jks
   - kafka-mirrormaker.keystore.jks
   - client.keystore.jks

## Configuration files:
- client-ssl.properties: For Java Kafka clients
- ssl_config.properties: For Kafka CLI tools

## Usage:
All keystores and truststores use password: changeit
Certificates are valid for 365 days.

## Docker Compose Mounts:
All certificates are mounted to: /etc/kafka/secrets
