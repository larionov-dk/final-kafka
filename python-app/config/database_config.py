"""
Конфигурация баз данных
"""
import os

# PostgreSQL конфигурация
POSTGRES_CONFIG = {
    'dbname': os.getenv('POSTGRES_DB', 'kafka_app_db'),
    'user': os.getenv('POSTGRES_USER', 'kafka_user'),
    'password': os.getenv('POSTGRES_PASSWORD', 'kafka_password'),
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5432'),
}

# Elasticsearch конфигурация
ELASTICSEARCH_CONFIG = {
    'hosts': [os.getenv('ELASTICSEARCH_HOST', 'http://elasticsearch:9200')],
    'timeout': 30,
}

# Таблицы базы данных
TABLES = {
    'products': '''
        CREATE TABLE IF NOT EXISTS products (
            id SERIAL PRIMARY KEY,
            product_id VARCHAR(100) UNIQUE NOT NULL,
            name VARCHAR(255) NOT NULL,
            description TEXT,
            price_amount DECIMAL(10,2),
            price_currency VARCHAR(10),
            category VARCHAR(100),
            brand VARCHAR(100),
            sku VARCHAR(100) UNIQUE NOT NULL,
            stock_available INTEGER DEFAULT 0,
            stock_reserved INTEGER DEFAULT 0,
            store_id VARCHAR(100),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            status VARCHAR(20) DEFAULT 'active'
        )
    ''',
    'search_logs': '''
        CREATE TABLE IF NOT EXISTS search_logs (
            id SERIAL PRIMARY KEY,
            query VARCHAR(255) NOT NULL,
            user_id VARCHAR(100),
            results_count INTEGER,
            search_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''',
    'banned_products': '''
        CREATE TABLE IF NOT EXISTS banned_products (
            id SERIAL PRIMARY KEY,
            sku VARCHAR(100) UNIQUE NOT NULL,
            reason TEXT,
            banned_by VARCHAR(100),
            banned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            is_active BOOLEAN DEFAULT TRUE
        )
    '''
}

# Elasticsearch индексы
ES_INDICES = {
    'products': {
        'mappings': {
            'properties': {
                'product_id': {'type': 'keyword'},
                'name': {'type': 'text', 'analyzer': 'standard'},
                'description': {'type': 'text'},
                'price_amount': {'type': 'float'},
                'price_currency': {'type': 'keyword'},
                'category': {'type': 'keyword'},
                'brand': {'type': 'keyword'},
                'sku': {'type': 'keyword'},
                'tags': {'type': 'keyword'},
                'store_id': {'type': 'keyword'},
                'created_at': {'type': 'date'},
                'updated_at': {'type': 'date'}
            }
        }
    }
}