CREATE TABLE IF NOT EXISTS auctions (
    id SERIAL PRIMARY KEY,
    title VARCHAR(200) NOT NULL,
    description TEXT,
    category VARCHAR(50) NOT NULL,
    seller_name VARCHAR(100) NOT NULL,
    starting_price NUMERIC(12,2) NOT NULL,
    current_highest_bid NUMERIC(12,2) NOT NULL,
    current_highest_bidder VARCHAR(100),
    status VARCHAR(20) NOT NULL DEFAULT 'open',
    starts_at TIMESTAMP NOT NULL DEFAULT now(),
    ends_at TIMESTAMP NOT NULL,
    winning_bid NUMERIC(12,2),
    winning_bidder VARCHAR(100),
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_auctions_status ON auctions(status);
CREATE INDEX IF NOT EXISTS idx_auctions_category ON auctions(category);
