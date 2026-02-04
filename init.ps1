# init.ps1 - Simple initialization

Write-Host "Initializing E-commerce System..." -ForegroundColor Green

# 1. Create Kafka topics
Write-Host "Creating Kafka topics..." -ForegroundColor Yellow

docker exec kafka-primary-1 kafka-topics --create `
    --bootstrap-server kafka-primary-1:9092 `
    --topic shop.products.raw `
    --partitions 3 `
    --replication-factor 3 `
    --if-not-exists `
    --command-config /etc/kafka/secrets/client-ssl.properties 2>$null

docker exec kafka-primary-1 kafka-topics --create `
    --bootstrap-server kafka-primary-1:9092 `
    --topic shop.products.filtered `
    --partitions 3 `
    --replication-factor 3 `
    --if-not-exists `
    --command-config /etc/kafka/secrets/client-ssl.properties 2>$null

# 2. Start services
Write-Host "Starting services..." -ForegroundColor Yellow
docker-compose up -d ecommerce-app

# 3. Wait a bit
Start-Sleep -Seconds 5

Write-Host "`nSUCCESS: System initialized!" -ForegroundColor Green
Write-Host "`nTest commands:" -ForegroundColor Cyan
Write-Host "  docker exec -it ecommerce-app python main.py shop-api --count 5" -ForegroundColor White
Write-Host "  docker exec -it ecommerce-app python main.py search --query 'test'" -ForegroundColor White
Write-Host "  docker exec -it ecommerce-app python main.py ban --sku TEST-123" -ForegroundColor White

# 7. Initialize HDFS
Write-Host ""
Write-Host "7. INITIALIZING HDFS..." -ForegroundColor Green

Write-Host "   Formatting HDFS..." -ForegroundColor Yellow
docker exec hadoop-namenode hdfs namenode -format -force 2>$null

Write-Host "   Starting HDFS services..." -ForegroundColor Yellow
docker-compose restart hadoop-namenode hadoop-datanode

Start-Sleep -Seconds 10

# 8. Create Kafka Connect topics
Write-Host ""
Write-Host "8. CREATING KAFKA CONNECT TOPICS..." -ForegroundColor Green

$connect_topics = @(
    "connect-file-configs",
    "connect-file-offsets", 
    "connect-file-statuses"
)

foreach ($topic in $connect_topics) {
    Write-Host "   Creating topic: $topic" -ForegroundColor Yellow
    
    docker exec kafka-primary-1 kafka-topics --create `
        --bootstrap-server kafka-primary-1:9092 `
        --topic $topic `
        --partitions 3 `
        --replication-factor 3 `
        --if-not-exists `
        --command-config /etc/kafka/secrets/client-ssl.properties 2>$null
}

Write-Host ""
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "SYSTEM FULLY INITIALIZED!" -ForegroundColor Green
Write-Host "==========================================" -ForegroundColor Cyan
