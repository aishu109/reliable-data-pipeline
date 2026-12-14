CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    row_count INTEGER NOT NULL CHECK(row_count > 0),
    total_minor INTEGER NOT NULL CHECK(total_minor > 0),
    loaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY,
    transaction_date TEXT NOT NULL,
    amount_minor INTEGER NOT NULL CHECK(amount_minor > 0),
    currency TEXT NOT NULL CHECK(currency = 'INR'),
    batch_id TEXT NOT NULL REFERENCES batches(batch_id)
);
CREATE INDEX IF NOT EXISTS idx_transactions_batch ON transactions(batch_id);
