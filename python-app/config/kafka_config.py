# python-app/config/kafka_config.py

import os

# Конфигурация Kafka Producer с SSL (используем PEM файлы)
PRODUCER_CONFIG = {
    'bootstrap.servers': 'kafka-primary-1:9093,kafka-primary-2:9093,kafka-primary-3:9093',
    'security.protocol': 'SSL',
    
    # Используем 'none' вместо пустой строки
    'ssl.endpoint.identification.algorithm': 'none',
    
    # Используем PEM файлы которые у вас есть
    'ssl.ca.location': '/app/secrets/ca.crt',
    'ssl.certificate.location': '/app/secrets/client.crt',
    'ssl.key.location': '/app/secrets/client.key',
    
    # Настройки производительности
    'acks': 'all',
    'retries': 3,
    'linger.ms': 5,
    'batch.num.messages': 1000,
    
    # Отладка (можно убрать если не нужно)
    # 'debug': 'security,broker',
}

# Конфигурация для Kafka Streams Consumer
STREAMS_CONSUMER_CONFIG = {
    'bootstrap.servers': 'kafka-primary-1:9093,kafka-primary-2:9093,kafka-primary-3:9093',
    'security.protocol': 'SSL',
    
    # Используем 'none' вместо пустой строки
    'ssl.endpoint.identification.algorithm': 'none',
    
    'ssl.ca.location': '/app/secrets/ca.crt',
    'ssl.certificate.location': '/app/secrets/client.crt',
    'ssl.key.location': '/app/secrets/client.key',
    'group.id': 'kafka-streams-processor',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
    'session.timeout.ms': 30000,
    'max.poll.interval.ms': 300000,
}

# Топики
TOPICS = {
    'shop_products_raw': 'shop.products.raw',
    'shop_products_validated': 'shop.products.validated',
    'shop_products_banned': 'shop.products.banned',
    'analytics_events': 'analytics.events',
    'shop_products_filtered': 'shop.products.filtered'
}