"""
Управление списком запрещенных товаров через CLI
"""
import click
import json
import time
from confluent_kafka import Producer
from config.kafka_config import PRODUCER_CONFIG, TOPICS
import psycopg2
from config.database_config import POSTGRES_CONFIG

class BannedProductsManager:
    """
    Менеджер для управления списком запрещенных товаров
    Соответствует требованию: "Настройте возможность управления списком через интерфейс командной строки"
    """
    
    def __init__(self):
        self.producer = Producer(PRODUCER_CONFIG)
    
    def add_banned_product(self, sku: str, reason: str, banned_by: str = 'admin'):
        """Добавление товара в список запрещенных"""
        
        # 1. Запись в файл
        with open('/app/data/banned_products.txt', 'a') as f:
            f.write(f"{sku}|{reason}|{banned_by}\n")
        
        # 2. Отправка в Kafka
        banned_event = {
            'action': 'add_banned',
            'sku': sku,
            'reason': reason,
            'banned_by': banned_by,
            'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        }
        
        self.producer.produce(
            TOPICS['banned_products'],
            key=sku.encode('utf-8'),
            value=json.dumps(banned_event).encode('utf-8'),
            callback=self._delivery_report
        )
        self.producer.flush()
        
        # 3. Сохранение в PostgreSQL
        self._save_to_postgres(sku, reason, banned_by)
        
        print(f"✅ Товар {sku} добавлен в список запрещенных")
        print(f"   Причина: {reason}")
        print(f"   Добавил: {banned_by}")
    
    def remove_banned_product(self, sku: str):
        """Удаление товара из списка запрещенных"""
        # Чтение файла
        try:
            with open('/app/data/banned_products.txt', 'r') as f:
                lines = f.readlines()
            
            # Удаление строки с указанным SKU
            new_lines = []
            removed = False
            
            for line in lines:
                if line.strip() and '|' in line:
                    current_sku = line.split('|')[0]
                    if current_sku != sku:
                        new_lines.append(line)
                    else:
                        removed = True
            
            if removed:
                # Перезапись файла
                with open('/app/data/banned_products.txt', 'w') as f:
                    f.writelines(new_lines)
                
                # Отправка события в Kafka
                unbanned_event = {
                    'action': 'remove_banned',
                    'sku': sku,
                    'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
                }
                
                self.producer.produce(
                    TOPICS['banned_products'],
                    key=sku.encode('utf-8'),
                    value=json.dumps(unbanned_event).encode('utf-8')
                )
                self.producer.flush()
                
                print(f"✅ Товар {sku} удален из списка запрещенных")
            else:
                print(f"❌ Товар {sku} не найден в списке запрещенных")
                
        except FileNotFoundError:
            print("❌ Файл со списком запрещенных товаров не найден")
    
    def list_banned_products(self):
        """Вывод списка запрещенных товаров"""
        try:
            with open('/app/data/banned_products.txt', 'r') as f:
                lines = f.readlines()
            
            banned_products = []
            
            for line in lines:
                line = line.strip()
                if line and '|' in line:
                    parts = line.split('|')
                    if len(parts) >= 2:
                        banned_products.append({
                            'sku': parts[0],
                            'reason': parts[1],
                            'banned_by': parts[2] if len(parts) > 2 else 'unknown'
                        })
            
            if banned_products:
                print("\n" + "="*60)
                print("📋 СПИСОК ЗАПРЕЩЕННЫХ ТОВАРОВ")
                print("="*60)
                
                for i, product in enumerate(banned_products, 1):
                    print(f"{i}. SKU: {product['sku']}")
                    print(f"   Причина: {product['reason']}")
                    print(f"   Добавил: {product['banned_by']}")
                    print()
                
                print(f"Всего: {len(banned_products)} товаров")
                print("="*60)
            else:
                print("📭 Список запрещенных товаров пуст")
                
        except FileNotFoundError:
            print("📭 Список запрещенных товаров пуст")
    
    def _save_to_postgres(self, sku: str, reason: str, banned_by: str):
        """Сохранение в PostgreSQL"""
        try:
            conn = psycopg2.connect(**POSTGRES_CONFIG)
            cursor = conn.cursor()
            
            cursor.execute("""
                INSERT INTO banned_products (sku, reason, banned_by)
                VALUES (%s, %s, %s)
                ON CONFLICT (sku) 
                DO UPDATE SET 
                    reason = EXCLUDED.reason,
                    banned_by = EXCLUDED.banned_by,
                    banned_at = CURRENT_TIMESTAMP,
                    is_active = TRUE
            """, (sku, reason, banned_by))
            
            conn.commit()
            conn.close()
            
        except Exception as e:
            print(f"⚠️ Ошибка сохранения в PostgreSQL: {e}")
    
    def _delivery_report(self, err, msg):
        """Callback для отчетов о доставке"""
        if err:
            print(f"⚠️ Ошибка отправки в Kafka: {err}")


@click.group()
def cli():
    """Управление запрещенными товарами"""
    pass

@cli.command()
@click.option('--sku', prompt='SKU товара', help='SKU запрещенного товара')
@click.option('--reason', prompt='Причина запрета', help='Причина запрета товара')
@click.option('--user', default='admin', help='Пользователь, добавивший запрет')
def add(sku, reason, user):
    """Добавить товар в список запрещенных"""
    manager = BannedProductsManager()
    manager.add_banned_product(sku, reason, user)

@cli.command()
@click.option('--sku', prompt='SKU товара', help='SKU товара для удаления')
def remove(sku):
    """Удалить товар из списка запрещенных"""
    manager = BannedProductsManager()
    manager.remove_banned_product(sku)

@cli.command()
def list():
    """Показать список запрещенных товаров"""
    manager = BannedProductsManager()
    manager.list_banned_products()

@cli.command()
@click.option('--file', default='/app/data/banned_products.txt', 
              help='Файл для загрузки списка запрещенных товаров')
def load(file):
    """Загрузить список запрещенных товаров из файла"""
    try:
        manager = BannedProductsManager()
        
        with open(file, 'r') as f:
            for line in f:
                line = line.strip()
                if line and '|' in line:
                    parts = line.split('|')
                    if len(parts) >= 2:
                        manager.add_banned_product(parts[0], parts[1])
        
        print(f"✅ Список загружен из файла {file}")
        
    except FileNotFoundError:
        print(f"❌ Файл {file} не найден")


def main():
    """Точка входа для CLI"""
    cli()

if __name__ == "__main__":
    main()