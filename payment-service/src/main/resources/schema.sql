CREATE TABLE IF NOT EXISTS payments (
    id SERIAL PRIMARY KEY,
    auction_id INTEGER NOT NULL,
    buyer_name VARCHAR(100) NOT NULL,
    amount NUMERIC(12,2) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);
