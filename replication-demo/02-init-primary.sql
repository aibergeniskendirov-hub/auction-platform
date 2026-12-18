CREATE ROLE replicator WITH REPLICATION LOGIN;
SELECT pg_create_physical_replication_slot('replica_slot');

CREATE TABLE bids_demo (
    id SERIAL PRIMARY KEY,
    auction_id INTEGER NOT NULL,
    bidder_name VARCHAR(100) NOT NULL,
    amount NUMERIC(12,2) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);
