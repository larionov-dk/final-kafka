import ssl
import os

def get_ssl_context():
    """Создание SSL контекста для подключения к Kafka"""
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE  # Для самоподписанных сертификатов
    
    # Если есть файлы сертификатов
    truststore_path = os.getenv('KAFKA_SSL_TRUSTSTORE_LOCATION', '/app/secrets/kafka.truststore.jks')
    keystore_path = os.getenv('KAFKA_SSL_KEYSTORE_LOCATION', '/app/secrets/client.keystore.jks')
    
    # Внимание: kafka-python требует PEM формат, а не JKS
    # Вам нужно будет сконвертировать JKS в PEM или использовать confluent-kafka
    return context