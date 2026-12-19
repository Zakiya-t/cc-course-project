-- ShopPulse Orders Microservice Database (orders-db)
CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    product_id INTEGER NOT NULL,
    product_name TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    total_amount REAL NOT NULL,
    payment_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    delivery_address TEXT NOT NULL DEFAULT 'Bengaluru 560001',
    payment_method TEXT NOT NULL DEFAULT 'UPI',
    status TEXT NOT NULL,
    created_at REAL NOT NULL
);

-- Transactional Outbox for reliable delivery to Ledger service
CREATE TABLE IF NOT EXISTS order_outbox (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    amount REAL NOT NULL,
    category TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    created_at REAL NOT NULL
);
