-- ShopPulse Payment Microservice Database (payments-db)
CREATE TABLE IF NOT EXISTS payments (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    amount REAL NOT NULL,
    payment_method TEXT NOT NULL DEFAULT 'UPI',
    status TEXT NOT NULL,
    created_at REAL NOT NULL
);
