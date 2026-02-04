"""
Инициализация и управление хранилищами данных
"""
import psycopg2
from elasticsearch import Elasticsearch
from config.database_config import POSTGRES_CONFIG, ELASTICSEARCH_CONFIG, TABLES, ES_INDICES
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DataStorageManager:
    """
    Менеджер для инициализации и управления хранилищами данных
    """
    
    def __init__(self):
        self.es = Elasticsearch(**ELASTICSEARCH_CONFIG)
    
    def init_postgres(self):
        """Инициализация PostgreSQL таблиц"""
        try:
            conn = psycopg2.connect(**POSTGRES_CONFIG)
            conn.autocommit = True
            cursor = conn.cursor()
            
            # Создание таблиц
            for table_name, create_sql in TABLES.items():
                cursor.execute(create_sql)
                logger.info(f"Created table: {table_name}")
            
            cursor.close()
            conn.close()
            
            logger.info("✅ PostgreSQL tables initialized successfully")
            
        except Exception as e:
            logger.error(f"❌ Error initializing PostgreSQL: {e}")
    
    def init_elasticsearch(self):
        """Инициализация Elasticsearch индексов"""
        try:
            # Создание индексов
            for index_name, index_config in ES_INDICES.items():
                if not self.es.indices.exists(index=index_name):
                    self.es.indices.create(
                        index=index_name,
                        body=index_config
                    )
                    logger.info(f"Created Elasticsearch index: {index_name}")
                else:
                    logger.info(f"Elasticsearch index already exists: {index_name}")
            
            logger.info("✅ Elasticsearch indices initialized successfully")
            
        except Exception as e:
            logger.error(f"❌ Error initializing Elasticsearch: {e}")
    
    def check_connections(self):
        """Проверка соединений с базами данных"""
        status = {
            'postgres': False,
            'elasticsearch': False
        }
        
        # Проверка PostgreSQL
        try:
            conn = psycopg2.connect(**POSTGRES_CONFIG)
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.close()
            conn.close()
            status['postgres'] = True
            logger.info("✅ PostgreSQL connection: OK")
        except Exception as e:
            logger.error(f"❌ PostgreSQL connection failed: {e}")
        
        # Проверка Elasticsearch
        try:
            if self.es.ping():
                status['elasticsearch'] = True
                logger.info("✅ Elasticsearch connection: OK")
            else:
                logger.error("❌ Elasticsearch connection failed")
        except Exception as e:
            logger.error(f"❌ Elasticsearch connection failed: {e}")
        
        return status


def initialize_databases():
    """Функция для инициализации всех баз данных"""
    manager = DataStorageManager()
    
    print("="*60)
    print("🔄 ИНИЦИАЛИЗАЦИЯ БАЗ ДАННЫХ")
    print("="*60)
    
    # Проверка соединений
    print("\n1. Проверка соединений...")
    connections = manager.check_connections()
    
    if all(connections.values()):
        print("✅ Все соединения установлены")
        
        # Инициализация PostgreSQL
        print("\n2. Инициализация PostgreSQL...")
        manager.init_postgres()
        
        # Инициализация Elasticsearch
        print("\n3. Инициализация Elasticsearch...")
        manager.init_elasticsearch()
        
        print("\n" + "="*60)
        print("✅ ИНИЦИАЛИЗАЦИЯ ЗАВЕРШЕНА")
        print("="*60)
    else:
        print("\n❌ Некоторые соединения не установлены:")
        for db, connected in connections.items():
            status = "✅ OK" if connected else "❌ FAILED"
            print(f"   {db}: {status}")


if __name__ == "__main__":
    initialize_databases()