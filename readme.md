📖 Оглавление
Обзор системы

Архитектура

Технологии

Безопасность

Установка и запуск

Использование

Мониторинг

Сценарии работы

🎯 Обзор системы
Это полноценная система обработки данных для электронной коммерции, построенная на Apache Kafka. Система обеспечивает:

Приём данных о товарах от магазинов

Потоковую обработку и фильтрацию данных

Хранение в различных системах (Elasticsearch, PostgreSQL)

Аналитику в реальном времени

Мониторинг и алертинг

✅ Ключевые особенности
Безопасность: Полная TLS-аутентификация, ACL, X.509 сертификаты

Отказоустойчивость: 2 кластера Kafka с репликацией и MirrorMaker

Масштабируемость: Все компоненты контейнеризированы

Мониторинг: Prometheus + Grafana + Alertmanager

🏗️ Архитектура
Диаграмма системы

┌─────────────────────────────────────────────────────────────┐
│                      SHOP API (Producer)                    │
│                    (shop_api.py)                            │
└───────────────────────┬─────────────────────────────────────┘
                        │ JSON/SSL
                        ▼
┌─────────────────────────────────────────────────────────────┐
│                 PRIMARY KAFKA CLUSTER                       │
│  3 brokers with TLS + ACL + Replication (factor=3)         │
│  Topics: shop.products.raw, client.requests.raw, etc.      │
└──────────────┬──────────────────────────────┬──────────────┘
               │                              │
               │ Kafka Streams               │ MirrorMaker 2
               │ Filtering                   │ (Cross-DC Replication)
               ▼                              ▼
┌─────────────────────────────┐    ┌─────────────────────────────┐
│   Filtered Topics           │    │   SECONDARY KAFKA CLUSTER   │
│   shop.products.filtered    │    │   3 brokers for analytics   │
└──────────────┬──────────────┘    └──────────────┬──────────────┘
               │                                   │
    ┌──────────┼──────────┐              ┌────────┴────────┐
    │          │          │              │                 │
    ▼          ▼          ▼              ▼                 ▼
Elasticsearch PostgreSQL File Sink      Spark           HDFS
   (Search)   (Logs)   (Debug)      (Analytics)     (Storage)
Компоненты системы
1. Источники данных
SHOP API (python-producer): Эмулятор магазина, отправляет товары в Kafka

CLIENT API (python-consumer): CLI для поиска товаров и получения рекомендаций

2. Обработка данных
Kafka Streams Processor: Фильтрация запрещённых товаров

MirrorMaker 2: Репликация между кластерами

Spark Analytics: Обработка данных для рекомендаций

3. Хранение данных
Elasticsearch: Полнотекстовый поиск товаров

PostgreSQL: Структурированные данные и логи

HDFS: Хранение данных для аналитики

4. Мониторинг
Prometheus: Сбор метрик

Grafana: Визуализация

Alertmanager: Уведомления

🔧 Технологии
Основной стек
Apache Kafka 7.4.0 с ZooKeeper

Python 3.9+ с библиотеками:

confluent-kafka для работы с Kafka

elasticsearch для поиска

psycopg2 для PostgreSQL

prometheus-client для метрик

Docker & Docker Compose для оркестрации

Базы данных и хранилища
PostgreSQL 15 – структурированные данные

Elasticsearch 8.11 – поиск и индексация

HDFS (Hadoop 3.2.1) – распределённое хранение

Аналитика
Apache Spark 3.5 – обработка данных

Kafka Connect – интеграция с файловой системой

Мониторинг
Prometheus 2.45 + Alertmanager 0.25

Grafana 10.1 с кастомными дашбордами

JMX Exporter для Kafka/ZooKeeper метрик

🔒 Безопасность
1. TLS/SSL Шифрование

# Все компоненты используют TLS
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:SSL,EXTERNAL:SSL
ZOOKEEPER_CLIENT_SECURE: "true"
Реализация:

Самоподписанные сертификаты X.509

Двусторонняя аутентификация (mTLS)

TLS 1.2/1.3 только

JKS хранилища с паролями

2. Управление доступом (ACL)

KAFKA_AUTHORIZER_CLASS_NAME: "kafka.security.authorizer.AclAuthorizer"
KAFKA_SUPER_USERS: "User:admin;User:client;User:kafka-mirrormaker"
KAFKA_SSL_PRINCIPAL_MAPPING_RULES: "RULE:^CN=([^,]*?),O=KafkaTest.*$/$1/"
Роли доступа:

admin: Полный доступ

client: Чтение/запись клиентских топиков

kafka-mirrormaker: Доступ для репликации

brokers: Только внутренняя коммуникация

3. X.509 Аутентификация

ZOOKEEPER_AUTH_PROVIDER_X509: org.apache.zookeeper.server.auth.X509AuthenticationProvider
KAFKA_SSL_CLIENT_AUTH: required
4. Сетевая изоляция
Каждый сервис в отдельном контейнере

Внутренняя сеть Docker

Публичные порты только для UI компонентов

Health checks для всех сервисов

🚀 Установка и запуск
Предварительные требования
Docker 20.10+

Docker Compose 2.0+

8+ GB RAM

20+ GB свободного места

1. Клонирование и настройка
bash
git clone <repository-url>
cd ecommerce-kafka-pipeline

# Создание необходимых директорий
mkdir -p {data,secrets,config,jmx-exporter,spark-apps,grafana/{provisioning/datasources,dashboards}}

# Генерация SSL сертификатов (если нет готовых)
./scripts/generate-certs.sh
2. Настройка переменных окружения
bash
cp .env.example .env
# Отредактируйте .env при необходимости
3. Запуск системы
bash
# Полный запуск всех сервисов
docker-compose up -d

# Только основные компоненты
docker-compose up -d zookeeper-primary kafka-primary-1 kafka-primary-2 kafka-primary-3

# Проверка статуса
docker-compose ps
docker-compose logs -f kafka-primary-1
4. Инициализация данных
bash
# Инициализация баз данных
docker-compose exec python-producer python /app/data_storage.py

# Загрузка тестовых данных
docker-compose exec python-producer python /app/shop_api.py --mode generate --count 50
5. Проверка работоспособности
bash
# Проверка Kafka
docker-compose exec kafka-primary-1 kafka-topics --bootstrap-server localhost:9092 --list --command-config /etc/kafka/secrets/client.properties

# Проверка Elasticsearch
curl http://localhost:9200/_cluster/health

# Проверка PostgreSQL
docker-compose exec postgres psql -U kafka_user -d kafka_app_db -c "SELECT COUNT(*) FROM products;"
💻 Использование
SHOP API (Отправка товаров)
bash
# Запуск эмулятора магазина
docker-compose exec python-producer python /app/shop_api.py --mode generate --count 100

# Из файла
docker-compose exec python-producer python /app/shop_api.py --mode file --file /app/data/products.json
CLIENT API (Поиск и рекомендации)
bash
# Поиск товаров
docker-compose exec python-consumer python /app/client_api.py search --query "умные часы" --user "user_001"

# Получение рекомендаций
docker-compose exec python-consumer python /app/client_api.py recommendations --user "user_001"
Управление запрещёнными товарами
bash
# Добавить товар в чёрный список
docker-compose exec python-producer python /app/banned_manager.py add --sku "SKU-BANNED-001" --reason "Контрафактная продукция"

# Просмотр списка
docker-compose exec python-producer python /app/banned_manager.py list

# Удалить из списка
docker-compose exec python-producer python /app/banned_manager.py remove --sku "SKU-BANNED-001"
📊 Мониторинг
Доступ к интерфейсам
Сервис	URL	Логин/Пароль
Kafka UI	http://localhost:8081	-
Grafana	http://localhost:3000	admin/admin
Prometheus	http://localhost:9090	-
Elasticsearch	http://localhost:9200	-
Kibana	http://localhost:5601	-
PGAdmin	http://localhost:5050	admin@example.com/admin123
Spark Master	http://localhost:18080	-
Дашборды Grafana
Kafka Overview – статус кластеров, топики, потребление

Banned Products Monitoring – статистика фильтрации

System Metrics – CPU, память, диски

Business Metrics – товары, поиски, рекомендации

Алерты Alertmanager
⚠️ KafkaBrokerDown – падение брокера более 1 минуты

⚠️ ZooKeeperDown – падение ZooKeeper

⚠️ KafkaUnderReplicatedPartitions – подрепликация > 5 мин

⚠️ KafkaLowDiskSpace – < 10% свободного места

🔄 Сценарии работы
Сценарий 1: Полный цикл обработки товара

1. Магазин → SHOP API → Kafka (shop.products.raw)
2. Kafka Streams → Проверка на запрещённые товары
3. Если разрешён → Kafka (shop.products.filtered)
4. Если запрещён → Логирование + Алерт
5. Elasticsearch → Индексация для поиска
6. PostgreSQL → Сохранение для аналитики
7. MirrorMaker → Репликация во второй кластер
8. Spark → Аналитика и рекомендации
Сценарий 2: Поиск клиентом

1. Клиент → CLIENT API → Поисковый запрос
2. Elasticsearch → Поиск по товарам
3. PostgreSQL → Логирование запроса
4. Kafka → Отправка события аналитики
5. Spark → Обновление рекомендательной модели
6. Kafka → Отправка рекомендаций клиенту
Сценарий 3: Мониторинг и алертинг

1. JMX Exporter → Сбор метрик Kafka
2. Prometheus → Хранение метрик
3. Grafana → Визуализация
4. Alertmanager → Проверка условий
5. Webhook/Slack/Email → Уведомления
📈 Метрики и алерты
Ключевые метрики Kafka
promql
# Статус брокеров
up{job="kafka-brokers-jmx"}

# Задержка репликации
kafka_server_replicamanager_leadershipchangems

# Throughput
rate(kafka_server_brokertopicmetrics_bytes_in_total[5m])

# Заблокированные товары
kafka_streams_banned_products_total
Пороги алертов
Critical: Брокер недоступен > 1 мин

Warning: Подрепликация > 5 мин

Warning: Диск < 15%

Info: Скорость обработки < 10 msg/сек

