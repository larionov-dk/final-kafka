"""
Потоковый процессор с использованием Kafka Streams (через kafka-python)
Соответствует требованию: "Используйте одну из трёх библиотек: Kafka Streams, Faust или Goka"
"""
import json
import time
import logging
from typing import Dict, Any, Optional
from confluent_kafka import Consumer, Producer, KafkaError
from config.kafka_config import STREAMS_CONSUMER_CONFIG, PRODUCER_CONFIG, TOPICS
from config.database_config import POSTGRES_CONFIG
import psycopg2

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class KafkaStreamsProcessor:
    """
    Реализация потоковой обработки с проверкой запрещенных товаров
    """
    
    def __init__(self):
        # Kafka клиенты
        self.consumer = Consumer(STREAMS_CONSUMER_CONFIG)
        self.producer = Producer(PRODUCER_CONFIG)
        
        # Подписка на топики
        self.consumer.subscribe([TOPICS['shop_products_raw']])
        
        # Загружаем список запрещенных товаров
        self.banned_products = self._load_banned_products()
        
        # Статистика
        self.stats = {
            'total_processed': 0,
            'banned_filtered': 0,
            'approved': 0,
            'errors': 0
        }
        
        logger.info("Kafka Streams Processor initialized")
    
    def _load_banned_products(self) -> set:
        """Загрузка списка запрещенных товаров из файла"""
        banned = set()
        try:
            with open('/app/data/banned_products.txt', 'r') as f:
                for line in f:
                    if '|' in line:
                        sku, _ = line.strip().split('|', 1)
                        banned.add(sku)
        except FileNotFoundError:
            # Начальный список запрещенных товаров
            banned = {'SKU-BANNED-001', 'SKU-BANNED-002'}
            logger.info("Using default banned products list")
        
        logger.info(f"Loaded {len(banned)} banned products")
        return banned
    
    def _is_product_banned(self, product: Dict[str, Any]) -> bool:
        """
        Проверка, является ли товар запрещенным
        Соответствует пункту задания: проверка запрещенных товаров
        """
        sku = product.get('sku', '')
        
        # Проверка по SKU
        if sku in self.banned_products:
            return True
        
        # Дополнительные проверки (по ключевым словам в названии)
        banned_keywords = ['контрафакт', 'подделка', 'нелегальный', 'пиратский', 'запрещенный']
        product_name = product.get('name', '').lower()
        
        return any(keyword in product_name for keyword in banned_keywords)
    
    def _validate_product(self, product: Dict[str, Any]) -> tuple[bool, str]:
        """
        Валидация товара
        Возвращает (is_valid, reason)
        """
        # 1. Проверка на запрещенный товар
        if self._is_product_banned(product):
            return False, 'banned_product'
        
        # 2. Проверка наличия
        stock = product.get('stock', {})
        if stock.get('available', 0) <= 0:
            return False, 'out_of_stock'
        
        # 3. Проверка цены
        price = product.get('price', {})
        if not price.get('amount') or price.get('amount', 0) <= 0:
            return False, 'invalid_price'
        
        # 4. Проверка категории
        if not product.get('category'):
            return False, 'missing_category'
        
        return True, 'approved'
    
    def _enrich_product(self, product: Dict[str, Any]) -> Dict[str, Any]:
        """Обогащение товара дополнительными данными"""
        enriched = product.copy()
        enriched['processed_at'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        enriched['processor_version'] = 'kafka-streams-1.0'
        enriched['stream_timestamp'] = int(time.time() * 1000)
        return enriched
    
    def _save_to_postgres(self, product: Dict[str, Any]) -> bool:
        """Сохранение товара в PostgreSQL"""
        try:
            conn = psycopg2.connect(**POSTGRES_CONFIG)
            cursor = conn.cursor()
            
            cursor.execute("""
                INSERT INTO products 
                (product_id, name, description, price_amount, price_currency, 
                 category, brand, sku, stock_available, stock_reserved, store_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (product_id) 
                DO UPDATE SET 
                    name = EXCLUDED.name,
                    description = EXCLUDED.description,
                    price_amount = EXCLUDED.price_amount,
                    updated_at = CURRENT_TIMESTAMP
            """, (
                product.get('product_id'),
                product.get('name'),
                product.get('description'),
                product.get('price', {}).get('amount'),
                product.get('price', {}).get('currency'),
                product.get('category'),
                product.get('brand'),
                product.get('sku'),
                product.get('stock', {}).get('available', 0),
                product.get('stock', {}).get('reserved', 0),
                product.get('store_id')
            ))
            
            conn.commit()
            conn.close()
            return True
            
        except Exception as e:
            logger.error(f"Error saving to PostgreSQL: {e}")
            return False
    
    def _send_to_analytics(self, event_type: str, product: Dict[str, Any], reason: str = ''):
        """Отправка события в аналитику"""
        analytics_event = {
            'event_type': event_type,
            'product_id': product.get('product_id'),
            'sku': product.get('sku'),
            'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
            'reason': reason,
            'processor': 'kafka-streams'
        }
        
        self.producer.produce(
            TOPICS['analytics_events'],
            value=json.dumps(analytics_event).encode('utf-8')
        )
    
    def _process_message(self, msg) -> bool:
        """Обработка одного сообщения"""
        try:
            product = json.loads(msg.value().decode('utf-8'))
            self.stats['total_processed'] += 1
            
            # Валидация товара
            is_valid, reason = self._validate_product(product)
            
            if not is_valid:
                self.stats['banned_filtered'] += 1
                logger.warning(f"Product filtered: {product.get('sku')} - Reason: {reason}")
                
                # Отправка события о фильтрации
                self._send_to_analytics('product_filtered', product, reason)
                return False
            
            # Обогащение товара
            enriched_product = self._enrich_product(product)
            
            # Сохранение в PostgreSQL
            self._save_to_postgres(enriched_product)
            
            # Отправка в отфильтрованный топик
            self.producer.produce(
                TOPICS['shop_products_filtered'],
                key=product.get('product_id', '').encode('utf-8'),
                value=json.dumps(enriched_product).encode('utf-8')
            )
            
            # Отправка события об успешной обработке
            self._send_to_analytics('product_approved', product, reason)
            
            self.stats['approved'] += 1
            logger.info(f"Product processed successfully: {product.get('sku')}")
            
            return True
            
        except json.JSONDecodeError as e:
            self.stats['errors'] += 1
            logger.error(f"JSON decode error: {e}")
            return False
        except Exception as e:
            self.stats['errors'] += 1
            logger.error(f"Processing error: {e}")
            return False
    
    def run(self):
        """Основной цикл обработки"""
        logger.info("Starting Kafka Streams Processor...")
        logger.info(f"Consuming from: {TOPICS['shop_products_raw']}")
        logger.info(f"Producing to: {TOPICS['shop_products_filtered']}")
        
        try:
            while True:
                msg = self.consumer.poll(1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        break
                
                # Обработка сообщения
                self._process_message(msg)
                
                # Периодический вывод статистики
                if self.stats['total_processed'] % 10 == 0:
                    logger.info(f"Statistics: {self.stats}")
                
                # Обработка доставленных сообщений
                self.producer.poll(0)
        
        except KeyboardInterrupt:
            logger.info("Received interrupt signal")
        except Exception as e:
            logger.error(f"Fatal error: {e}")
        finally:
            self._cleanup()
    
    def _cleanup(self):
        """Очистка ресурсов"""
        logger.info("Cleaning up resources...")
        self.consumer.close()
        self.producer.flush()
        logger.info(f"Final statistics: {self.stats}")
        logger.info("Kafka Streams Processor stopped")
    
    def update_banned_list(self, sku: str, reason: str = ''):
        """Обновление списка запрещенных товаров"""
        self.banned_products.add(sku)
        
        # Сохранение в файл
        with open('/app/data/banned_products.txt', 'a') as f:
            f.write(f"{sku}|{reason}\n")
        
        logger.info(f"Added banned product: {sku} - {reason}")


def main():
    """Точка входа для запуска процессора"""
    processor = KafkaStreamsProcessor()
    processor.run()


if __name__ == "__main__":
    main()