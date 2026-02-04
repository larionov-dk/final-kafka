from confluent_kafka import Producer, Consumer, KafkaError
import json
import ssl

def create_kafka_producer(config=None):
    """Создание Kafka Producer с SSL"""
    base_config = {
        'bootstrap.servers': 'kafka-primary-1:9092,kafka-primary-2:9092,kafka-primary-3:9092',
        'security.protocol': 'SSL',
        'ssl.ca.location': None,
        'ssl.certificate.location': None,
        'ssl.key.location': None,
        'ssl.endpoint.identification.algorithm': 'none',
        'acks': 'all',
        'retries': 3,
    }
    
    if config:
        base_config.update(config)
    
    return Producer(base_config)

def create_kafka_consumer(topic, group_id, config=None):
    """Создание Kafka Consumer с SSL"""
    base_config = {
        'bootstrap.servers': 'kafka-primary-1:9092,kafka-primary-2:9092,kafka-primary-3:9092',
        'security.protocol': 'SSL',
        'ssl.ca.location': None,
        'ssl.certificate.location': None,
        'ssl.key.location': None,
        'ssl.endpoint.identification.algorithm': 'none',
        'group.id': group_id,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        'session.timeout.ms': 6000,
    }
    
    if config:
        base_config.update(config)
    
    consumer = Consumer(base_config)
    consumer.subscribe([topic])
    return consumer

def delivery_report(err, msg):
    """Callback для отчетов о доставке"""
    if err:
        print(f'Ошибка доставки: {err}')
    else:
        print(f'Сообщение доставлено в {msg.topic()} [{msg.partition()}]')