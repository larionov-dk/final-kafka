FROM python:3.11-slim

WORKDIR /app

# Установка минимальных зависимостей
RUN apt-get update && apt-get install -y \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Копирование зависимостей
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Копирование всех Python файлов
COPY *.py ./
COPY data/ ./data/

# Увеличение памяти для Elasticsearch (если нужно)
ENV ES_JAVA_OPTS="-Xms512m -Xmx512m"

CMD ["python", "main.py", "start_all"]