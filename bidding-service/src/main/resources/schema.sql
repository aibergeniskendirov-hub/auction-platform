-- one row per auction, this is the row we lock with SELECT ... FOR UPDATE
-- to make "is this bid the new highest?" atomic under concurrent bids
CREATE TABLE IF NOT EXISTS auction_state (
    auction_id INTEGER PRIMARY KEY,
    current_highest_bid NUMERIC(12,2) NOT NULL,
    current_highest_bidder VARCHAR(100),
    status VARCHAR(20) NOT NULL DEFAULT 'open'
);

-- append-only log of every bid ever placed, partitioned by auction_id
-- so bids for different auctions physically live in different partitions
CREATE TABLE IF NOT EXISTS bids (
    id SERIAL,
    auction_id INTEGER NOT NULL,
    bidder_name VARCHAR(100) NOT NULL,
    amount NUMERIC(12,2) NOT NULL,
    accepted BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (id, auction_id)
) PARTITION BY HASH (auction_id);

CREATE TABLE IF NOT EXISTS bids_p0 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE IF NOT EXISTS bids_p1 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE IF NOT EXISTS bids_p2 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE IF NOT EXISTS bids_p3 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE INDEX IF NOT EXISTS idx_bids_auction_id ON bids(auction_id);
