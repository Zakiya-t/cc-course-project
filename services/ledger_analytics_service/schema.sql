-- ShopPulse Ledger & Analytics Microservice Database (ledger-db)
CREATE TABLE IF NOT EXISTS ledger_entries (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    amount REAL NOT NULL,
    category TEXT NOT NULL,
    created_at REAL NOT NULL
);
