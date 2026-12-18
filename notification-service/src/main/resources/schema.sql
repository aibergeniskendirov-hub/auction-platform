CREATE TABLE IF NOT EXISTS notifications (
    id SERIAL PRIMARY KEY,
    auction_id INTEGER NOT NULL,
    recipient VARCHAR(100) NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);
