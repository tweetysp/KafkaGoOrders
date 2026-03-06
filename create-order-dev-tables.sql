-- create-order-dev-tables.sql
-- Выполняется от суперпользователя orders_service_user

-- ================================================
-- 1. СОЗДАНИЕ ПОЛЬЗОВАТЕЛЯ ORDER_DEV
-- ================================================
CREATE USER order_dev WITH PASSWORD 'PASSWORD_4567';

-- ================================================
-- 2. ДОБАВЛЕНИЕ ПРАВ НА БАЗУ ORDER_SERVICE_DB И ТАБЛИЦЫ
-- ================================================
-- Возможность подключаться к базе
GRANT CONNECT ON DATABASE order_service_db TO order_dev;

-- Все права на схему public
GRANT CREATE ON SCHEMA public TO order_dev;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO orders_service_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO orders_service_user;

-- ================================================
-- 3. ПЕРЕКЛЮЧЕНИЕ НА ORDER_DEV И СОЗДАНИЕ ТАБЛИЦ
-- ================================================
\c order_service_db order_dev;

-- 3.1. Таблица ЗАКАЗЫ (orders) с JSONB полями
CREATE TABLE IF NOT EXISTS orders (
    id SERIAL PRIMARY KEY,
    order_uid VARCHAR(50) UNIQUE NOT NULL,
    track_number VARCHAR(50),
    entry VARCHAR(20),
    locale VARCHAR(10),
    internal_signature TEXT,
    customer_id VARCHAR(50),
    delivery_service VARCHAR(50),
    shardkey VARCHAR(20),
    sm_id INTEGER,
    date_created TIMESTAMP WITH TIME ZONE,
    oof_shard VARCHAR(20),
    -- JSONB поля для сложных объектов
    delivery JSONB NOT NULL,
    payment JSONB NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

COMMENT ON TABLE orders IS 'Основная таблица заказов с JSONB полями для delivery и payment';
COMMENT ON COLUMN orders.delivery IS 'Вся информация о доставке в JSON формате';
COMMENT ON COLUMN orders.payment IS 'Вся информация об оплате в JSON формате';

-- 3.2. Таблица ТОВАРЫ (items) - отдельно для удобного поиска
CREATE TABLE IF NOT EXISTS items (
    id SERIAL PRIMARY KEY,
    order_uid VARCHAR(50) REFERENCES orders(order_uid) ON DELETE CASCADE,
    chrt_id BIGINT NOT NULL,
    track_number VARCHAR(50),
    price DECIMAL(15,2),
    rid VARCHAR(50) NOT NULL,
    name VARCHAR(255) NOT NULL,
    sale INTEGER,
    size VARCHAR(20),
    total_price DECIMAL(15,2),
    nm_id BIGINT,
    brand VARCHAR(100),
    status INTEGER
);

COMMENT ON TABLE items IS 'Товары в заказе из JSON items массива';

-- ================================================
-- 4. СОЗДАНИЕ ИНДЕКСОВ ДЛЯ БЫСТРОГО ПОИСКА
-- ================================================
-- Индексы для orders
CREATE INDEX IF NOT EXISTS idx_orders_order_uid ON orders(order_uid);
CREATE INDEX IF NOT EXISTS idx_orders_track_number ON orders(track_number);
CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_date_created ON orders(date_created);

-- GIN индексы для поиска внутри JSONB (очень полезно!)
CREATE INDEX IF NOT EXISTS idx_orders_delivery_city ON orders USING gin ((delivery->'city'));
CREATE INDEX IF NOT EXISTS idx_orders_delivery_email ON orders USING gin ((delivery->'email'));
CREATE INDEX IF NOT EXISTS idx_orders_payment_provider ON orders USING gin ((payment->'provider'));

-- Индексы для items
CREATE INDEX IF NOT EXISTS idx_items_order_uid ON items(order_uid);
CREATE INDEX IF NOT EXISTS idx_items_chrt_id ON items(chrt_id);
CREATE INDEX IF NOT EXISTS idx_items_name ON items(name);
CREATE INDEX IF NOT EXISTS idx_items_brand ON items(brand);