param(
    [string]$outputDir = ".\secrets",
    [string]$password = "changeit"
)

# Удаляем старые сертификаты
if (Test-Path $outputDir) {
    Remove-Item -Path $outputDir -Recurse -Force
}

# Создаем директории
New-Item -ItemType Directory -Path $outputDir -Force | Out-Null

Write-Host "=== Generating SSL Certificates for Kafka Multi-Cluster ===" -ForegroundColor Green

# 1. Создаем Root CA
openssl genrsa -out "$outputDir\ca.key" 4096
openssl req -new -x509 -days 3650 -key "$outputDir\ca.key" -out "$outputDir\ca.crt" -subj "/C=RU/ST=Moscow/L=Moscow/O=KafkaTest/CN=KafkaRootCA"

# 2. Создаем общий truststore
keytool -import -trustcacerts -noprompt -alias ca -file "$outputDir\ca.crt" -keystore "$outputDir\kafka.truststore.jks" -storepass $password

# 3. Создаем файлы с паролями
@"
$password
"@ | Out-File -FilePath "$outputDir\keystore_creds" -Encoding ASCII

@"
$password
"@ | Out-File -FilePath "$outputDir\key_creds" -Encoding ASCII

@"
$password
"@ | Out-File -FilePath "$outputDir\truststore_creds" -Encoding ASCII

# 4. Список сервисов с их конфигурациями
$services = @(
    @{ Name = "zookeeper-1"; CN = "zookeeper-1"; O = "KafkaTest" },
    @{ Name = "zookeeper-2"; CN = "zookeeper-2"; O = "KafkaTest" },
    @{ Name = "kafka-primary-1"; CN = "kafka-primary-1"; O = "KafkaTest" },
    @{ Name = "kafka-primary-2"; CN = "kafka-primary-2"; O = "KafkaTest" },
    @{ Name = "kafka-primary-3"; CN = "kafka-primary-3"; O = "KafkaTest" },
    @{ Name = "kafka-secondary-1"; CN = "kafka-secondary-1"; O = "KafkaTest" },
    @{ Name = "kafka-secondary-2"; CN = "kafka-secondary-2"; O = "KafkaTest" },
    @{ Name = "kafka-secondary-3"; CN = "kafka-secondary-3"; O = "KafkaTest" },
    @{ Name = "kafka-mirrormaker"; CN = "kafka-mirrormaker"; O = "KafkaTest" },
    @{ Name = "client"; CN = "client"; O = "KafkaTest" }
)

# 5. Генерируем сертификаты для каждого сервиса
foreach ($service in $services) {
    $name = $service.Name
    $cn = $service.CN
    $org = $service.O
    
    Write-Host "Generating certificate for: $name (CN=$cn)" -ForegroundColor Yellow
    
    # Определяем дополнительные DNS имена в зависимости от сервиса
    $dnsNames = @("localhost", $name)
    
    # Для брокеров добавляем дополнительные DNS имена
    if ($name -match "kafka-") {
        $dnsNames += $name.Replace("kafka-", "")
    }
    
    # Создаем конфиг файл с SAN
    $configFile = "$outputDir\$name.cnf"
    
    # Формируем SAN секцию
    $sanSection = @()
    $index = 1
    foreach ($dns in $dnsNames) {
        $sanSection += "DNS.$index = $dns"
        $index++
    }
    
    # Добавляем Docker внутренние IP (для локальных тестов)
    $sanSection += "IP.1 = 127.0.0.1"
    $sanSection += "IP.2 = 172.18.0.1"
    
    $configContent = @"
[ req ]
default_bits = 2048
prompt = no
default_md = sha256
req_extensions = req_ext
distinguished_name = dn

[ dn ]
C = RU
ST = Moscow
L = Moscow
O = $org
CN = $cn

[ req_ext ]
subjectAltName = @alt_names
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth

[ alt_names ]
$($sanSection -join "`n")
"@
    
    $configContent | Out-File -FilePath $configFile -Encoding UTF8
    
    # Генерируем приватный ключ
    openssl genrsa -out "$outputDir\$name.key" 2048
    
    # Создаем CSR (Certificate Signing Request)
    openssl req -new -key "$outputDir\$name.key" -out "$outputDir\$name.csr" -config $configFile
    
    # Создаем файл с расширениями для подписи
    $extFile = "$outputDir\$name.ext"
    $extContent = @"
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage = digitalSignature, keyEncipherment, keyAgreement
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = @alt_names

[ alt_names ]
$($sanSection -join "`n")
"@
    
    $extContent | Out-File -FilePath $extFile -Encoding UTF8
    
    # Подписываем сертификат
    openssl x509 -req -in "$outputDir\$name.csr" `
        -CA "$outputDir\ca.crt" `
        -CAkey "$outputDir\ca.key" `
        -CAcreateserial `
        -out "$outputDir\$name.crt" `
        -days 365 `
        -sha256 `
        -extfile $extFile
    
    # Создаем PKCS12 файл
    openssl pkcs12 -export `
        -in "$outputDir\$name.crt" `
        -inkey "$outputDir\$name.key" `
        -out "$outputDir\$name.p12" `
        -name $name `
        -password "pass:$password"
    
    # Конвертируем в JKS формат
    keytool -importkeystore `
        -srckeystore "$outputDir\$name.p12" `
        -srcstoretype PKCS12 `
        -srcstorepass $password `
        -destkeystore "$outputDir\$name.keystore.jks" `
        -deststoretype JKS `
        -deststorepass $password `
        -destkeypass $password
    
    # Добавляем сертификат в общий truststore
    keytool -import -trustcacerts -noprompt `
        -alias $name `
        -file "$outputDir\$name.crt" `
        -keystore "$outputDir\kafka.truststore.jks" `
        -storepass $password
    
    # Очищаем временные файлы
    Remove-Item "$outputDir\$name.cnf", "$outputDir\$name.ext", "$outputDir\$name.csr", "$outputDir\$name.p12" -ErrorAction SilentlyContinue
}

# 6. Создаем дополнительные файлы конфигурации

# client-ssl.properties для Java клиентов
@"
# SSL Configuration for Kafka Clients
security.protocol=SSL
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password=$password
ssl.keystore.location=/etc/kafka/secrets/client.keystore.jks
ssl.keystore.password=$password
ssl.key.password=$password
ssl.endpoint.identification.algorithm=
"@ | Out-File -FilePath "$outputDir\client-ssl.properties" -Encoding UTF8

# ssl_config.properties для Kafka инструментов
@"
# Kafka SSL Configuration
security.protocol=SSL
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password=$password
ssl.keystore.location=/etc/kafka/secrets/client.keystore.jks
ssl.keystore.password=$password
ssl.key.password=$password
ssl.endpoint.identification.algorithm=
"@ | Out-File -FilePath "$outputDir\ssl_config.properties" -Encoding UTF8

# 7. Создаем README файл
@"
# SSL Certificates for Kafka Multi-Cluster

## Certificates generated:
1. Root CA (ca.crt, ca.key)
2. Truststore: kafka.truststore.jks (password: $password)
3. Keystores for each service:
   - zookeeper-1.keystore.jks
   - zookeeper-2.keystore.jks
   - kafka-primary-1.keystore.jks
   - kafka-primary-2.keystore.jks
   - kafka-primary-3.keystore.jks
   - kafka-secondary-1.keystore.jks
   - kafka-secondary-2.keystore.jks
   - kafka-secondary-3.keystore.jks
   - kafka-mirrormaker.keystore.jks
   - client.keystore.jks

## Additional files:
- ca.crt - Root certificate
- *.key - Private keys
- *.crt - Signed certificates
- client-ssl.properties - SSL config for Java clients
- ssl_config.properties - SSL config for CLI tools

## Configuration files:
- client-ssl.properties: For Java Kafka clients
- ssl_config.properties: For Kafka CLI tools

## Usage:
All keystores and truststores use password: $password
Certificates are valid for 365 days.

## Docker Compose Mounts:
All certificates are mounted to: /etc/kafka/secrets
"@ | Out-File -FilePath "$outputDir\README.md" -Encoding UTF8

Write-Host "`n=== SSL Generation Complete! ===" -ForegroundColor Green
Write-Host "Generated certificates for:" -ForegroundColor Yellow
foreach ($service in $services) {
    Write-Host "  - $($service.Name)" -ForegroundColor Cyan
}
Write-Host "`nOutput directory: $outputDir" -ForegroundColor Yellow
Write-Host "Truststore: $outputDir\kafka.truststore.jks" -ForegroundColor Yellow
Write-Host "Password for all keystores/truststores: $password" -ForegroundColor Yellow

@"
KafkaServer {
};
Client {
};
"@ | Out-File -FilePath "$outputDir\kafka-jaas.conf" -Encoding UTF8