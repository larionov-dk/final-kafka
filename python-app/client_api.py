"""
CLIENT API
Поиск товаров и получение рекомендаций
"""
import click
import json
import time
import logging
from typing import List, Dict, Any
from elasticsearch import Elasticsearch
import psycopg2
from confluent_kafka import Producer, Consumer
from config.kafka_config import PRODUCER_CONFIG, TOPICS
from config.database_config import POSTGRES_CONFIG, ELASTICSEARCH_CONFIG

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class ClientAPI:
    """
    API клиента для поиска товаров и получения рекомендаций
    """
    
    def __init__(self):
        # Elasticsearch для поиска
        self.es = Elasticsearch(**ELASTICSEARCH_CONFIG)
        
        # PostgreSQL для хранения логов
        self.pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
        
        # Kafka для аналитики
        self.producer = Producer(PRODUCER_CONFIG)
        
        # Kafka для получения рекомендаций
        self.recommendations_consumer = Consumer({
            'bootstrap.servers': 'kafka-primary-1:9092',
            'group.id': 'client-api-consumer',
            'auto.offset.reset': 'latest'
        })
        self.recommendations_consumer.subscribe([TOPICS['recommendations']])
        
        logger.info("Client API initialized")
    
    def search_products(self, query: str, user_id: str = 'anonymous') -> List[Dict[str, Any]]:
        """
        Поиск товаров по имени
        Соответствует требованию: "поиск информации о товаре по его имени"
        """
        logger.info(f"Searching for: '{query}'")
        
        results = []
        
        try:
            # Поиск в Elasticsearch
            es_response = self.es.search(
                index='products',
                body={
                    "query": {
                        "multi_match": {
                            "query": query,
                            "fields": ["name^3", "description", "category", "brand"],
                            "fuzziness": "AUTO"
                        }
                    },
                    "size": 20,
                    "sort": [
                        {"_score": {"order": "desc"}},
                        {"price.amount": {"order": "asc"}}
                    ]
                }
            )
            
            for hit in es_response['hits']['hits']:
                product = hit['_source']
                product['score'] = hit['_score']
                results.append(product)
            
            # Сохранение лога поиска в PostgreSQL
            self._save_search_log(query, user_id, len(results))
            
            # Отправка события в Kafka для аналитики
            self._send_search_analytics(query, user_id, len(results))
            
            logger.info(f"Found {len(results)} products in Elasticsearch")
            
        except Exception as e:
            logger.error(f"Search error: {e}")
        
        # Также поиск в PostgreSQL (если Elasticsearch не нашел)
        if not results:
            results = self._search_in_postgres(query)
        
        return results
    
    def _search_in_postgres(self, query: str) -> List[Dict[str, Any]]:
        """Поиск товаров в PostgreSQL"""
        results = []
        
        try:
            cursor = self.pg_conn.cursor()
            cursor.execute("""
                SELECT product_id, name, description, price_amount, price_currency,
                       category, brand, sku, stock_available
                FROM products 
                WHERE name ILIKE %s OR description ILIKE %s OR category ILIKE %s
                ORDER BY price_amount
                LIMIT 20
            """, (f'%{query}%', f'%{query}%', f'%{query}%'))
            
            columns = [desc[0] for desc in cursor.description]
            
            for row in cursor.fetchall():
                product = dict(zip(columns, row))
                # Форматируем для совместимости
                product['price'] = {
                    'amount': product.pop('price_amount'),
                    'currency': product.pop('price_currency')
                }
                product['stock'] = {
                    'available': product.pop('stock_available'),
                    'reserved': 0
                }
                results.append(product)
            
            logger.info(f"Found {len(results)} products in PostgreSQL")
            
        except Exception as e:
            logger.error(f"PostgreSQL search error: {e}")
        
        return results
    
    def _save_search_log(self, query: str, user_id: str, results_count: int):
        """Сохранение лога поиска в PostgreSQL"""
        try:
            cursor = self.pg_conn.cursor()
            cursor.execute("""
                INSERT INTO search_logs (query, user_id, results_count)
                VALUES (%s, %s, %s)
            """, (query, user_id, results_count))
            self.pg_conn.commit()
            
        except Exception as e:
            logger.error(f"Error saving search log: {e}")
    
    def _send_search_analytics(self, query: str, user_id: str, results_count: int):
        """Отправка аналитики поиска в Kafka"""
        try:
            analytics_event = {
                'event_type': 'product_search',
                'query': query,
                'user_id': user_id,
                'results_count': results_count,
                'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                'source': 'client_api'
            }
            
            self.producer.produce(
                TOPICS['client_requests'],
                value=json.dumps(analytics_event).encode('utf-8')
            )
            self.producer.flush()
            
        except Exception as e:
            logger.error(f"Error sending analytics: {e}")
    
    def get_recommendations(self, user_id: str = 'default_user') -> List[Dict[str, Any]]:
        """
        Получение персонализированных рекомендаций
        Соответствует требованию: "получение персонализированных рекомендаций"
        """
        logger.info(f"Getting recommendations for user: {user_id}")
        
        # Отправка запроса на рекомендации
        request = {
            'event_type': 'get_recommendations',
            'user_id': user_id,
            'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        }
        
        self.producer.produce(
            TOPICS['client_requests'],
            key=user_id.encode('utf-8'),
            value=json.dumps(request).encode('utf-8')
        )
        self.producer.flush()
        
        logger.info("Recommendation request sent, waiting for response...")
        
        # Ожидание рекомендаций (таймаут 5 секунд)
        recommendations = self._wait_for_recommendations(user_id, timeout=5)
        
        if recommendations:
            logger.info(f"Received {len(recommendations)} recommendations")
            return recommendations
        else:
            logger.info("No recommendations received, returning popular products")
            return self._get_popular_products()
    
    def _wait_for_recommendations(self, user_id: str, timeout: int = 5) -> List[Dict[str, Any]]:
        """Ожидание рекомендаций из Kafka"""
        start_time = time.time()
        
        while time.time() - start_time < timeout:
            msg = self.recommendations_consumer.poll(1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                continue
            
            try:
                data = json.loads(msg.value().decode('utf-8'))
                if data.get('user_id') == user_id:
                    return data.get('products', [])
            except:
                continue
        
        return []
    
    def _get_popular_products(self) -> List[Dict[str, Any]]:
        """Получение популярных товаров (запасной вариант)"""
        try:
            cursor = self.pg_conn.cursor()
            cursor.execute("""
                SELECT product_id, name, price_amount, category, sku
                FROM products 
                WHERE stock_available > 0
                ORDER BY stock_available DESC
                LIMIT 5
            """)
            
            results = []
            for row in cursor.fetchall():
                product = {
                    'product_id': row[0],
                    'name': row[1],
                    'price': {'amount': row[2], 'currency': 'RUB'},
                    'category': row[3],
                    'sku': row[4]
                }
                results.append(product)
            
            return results
            
        except Exception as e:
            logger.error(f"Error getting popular products: {e}")
            return []
    
    def format_results(self, products: List[Dict[str, Any]]) -> str:
        """Форматирование результатов для вывода"""
        if not products:
            return "No products found"
        
        output = []
        for i, product in enumerate(products, 1):
            output.append(f"{i}. {product.get('name')}")
            output.append(f"   SKU: {product.get('sku')}")
            output.append(f"   Price: {product.get('price', {}).get('amount')} {product.get('price', {}).get('currency')}")
            output.append(f"   Category: {product.get('category')}")
            output.append(f"   Available: {product.get('stock', {}).get('available', 0)}")
            if 'score' in product:
                output.append(f"   Score: {product['score']:.2f}")
            output.append("")
        
        return "\n".join(output)
    
    def close(self):
        """Закрытие соединений"""
        self.pg_conn.close()
        self.recommendations_consumer.close()
        self.producer.flush()
        logger.info("Client API connections closed")


@click.group()
def cli():
    """CLIENT API - Интерфейс для клиентов"""
    pass

@cli.command()
@click.option('--query', prompt='Search query', help='Product name to search for')
@click.option('--user', default='anonymous', help='User ID for analytics')
def search(query, user):
    """Search for products by name"""
    api = ClientAPI()
    try:
        results = api.search_products(query, user)
        print("\n" + "="*60)
        print(f"SEARCH RESULTS FOR: '{query}'")
        print("="*60)
        print(api.format_results(results))
    finally:
        api.close()

@cli.command()
@click.option('--user', default='default_user', help='User ID for recommendations')
def recommendations(user):
    """Get personalized recommendations"""
    api = ClientAPI()
    try:
        results = api.get_recommendations(user)
        print("\n" + "="*60)
        print(f"RECOMMENDATIONS FOR: {user}")
        print("="*60)
        print(api.format_results(results))
    finally:
        api.close()

def main():
    """Точка входа для CLI"""
    cli()

if __name__ == "__main__":
    main()