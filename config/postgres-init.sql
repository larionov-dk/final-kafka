-- Создание таблиц для PostgreSQL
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
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS search_logs (
    id SERIAL PRIMARY KEY,
    query VARCHAR(255) NOT NULL,
    user_id VARCHAR(100),
    results_count INTEGER,
    search_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS banned_products (
    id SERIAL PRIMARY KEY,
    sku VARCHAR(100) UNIQUE NOT NULL,
    reason TEXT,
    banned_by VARCHAR(100),
    banned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);