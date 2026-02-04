"""
Простая аналитическая система (базовый вариант)
"""
import json
import time
from confluent_kafka import Consumer, Producer
from config.kafka_config import STREAMS_CONSUMER_CONFIG, PRODUCER_CONFIG, TOPICS

class BasicAnalytics:
    """
    Базовая аналитическая система
    Соответствует требованию: "Базовый вариант аналитической системы"
    """
    
    def __init__(self):
        # Consumer для аналитических событий
        self.consumer = Consumer({
            **STREAMS_CONSUMER_CONFIG,
            'group.id': 'analytics-processor'
        })
        self.consumer.subscribe([TOPICS['analytics_events']])
        
        # Producer для рекомендаций
        self.producer = Producer(PRODUCER_CONFIG)
        
        # Простая статистика в памяти
        self.stats = {
            'total_events': 0,
            'search_events': 0,
            'product_events': 0,
            'users': set()
        }
    
    def process_analytics(self):
        """Обработка аналитических событий"""
        print("📊 Аналитическая система запущена")
        
        try:
            while True:
                msg = self.consumer.poll(1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    continue
                
                try:
                    event = json.loads(msg.value().decode('utf-8'))
                    self._process_event(event)
                    
                    # Периодическая генерация рекомендаций
                    if self.stats['total_events'] % 10 == 0:
                        self._generate_recommendations()
                    
                except json.JSONDecodeError:
                    print("⚠️ Ошибка декодирования JSON")
                    
        except KeyboardInterrupt:
            print("\n🛑 Остановка аналитической системы...")
        finally:
            self.consumer.close()
            print(f"📈 Финальная статистика: {self.stats}")
    
    def _process_event(self, event: dict):
        """Обработка одного события"""
        event_type = event.get('event_type', '')
        user_id = event.get('user_id', '')
        
        self.stats['total_events'] += 1
        
        if user_id:
            self.stats['users'].add(user_id)
        
        if 'search' in event_type:
            self.stats['search_events'] += 1
            print(f"🔍 Поисковое событие: {event.get('query')}")
            
        elif 'product' in event_type:
            self.stats['product_events'] += 1
            status = 'одобрен' if 'approved' in event_type else 'отклонен'
            print(f"📦 Товар {status}: {event.get('sku')}")
        
        # Вывод статистики каждые 20 событий
        if self.stats['total_events'] % 20 == 0:
            print(f"\n📊 Статистика (всего {self.stats['total_events']} событий):")
            print(f"   Поисков: {self.stats['search_events']}")
            print(f"   Товаров: {self.stats['product_events']}")
            print(f"   Уникальных пользователей: {len(self.stats['users'])}")
    
    def _generate_recommendations(self):
        """Генерация простых рекомендаций"""
        # Простая логика рекомендаций (можно заменить на сложную)
        recommendations = {
            'user_id': 'default_user',
            'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
            'products': [
                {
                    'product_id': 'rec_001',
                    'name': 'Рекомендуемый товар 1',
                    'price': {'amount': 1999.99, 'currency': 'RUB'},
                    'reason': 'Популярный в вашем регионе'
                },
                {
                    'product_id': 'rec_002',
                    'name': 'Рекомендуемый товар 2',
                    'price': {'amount': 2999.99, 'currency': 'RUB'},
                    'reason': 'Похож на просмотренные вами товары'
                }
            ]
        }
        
        # Отправка рекомендаций в Kafka
        self.producer.produce(
            TOPICS['recommendations'],
            key='default_user'.encode('utf-8'),
            value=json.dumps(recommendations).encode('utf-8')
        )
        self.producer.flush()
        
        print("🎯 Сгенерированы рекомендации")


def main():
    """Точка входа для аналитической системы"""
    analytics = BasicAnalytics()
    analytics.process_analytics()

if __name__ == "__main__":
    main()