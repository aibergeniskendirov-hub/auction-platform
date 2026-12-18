Final Exam Project - Online Auction Platform
Language: Java (Spring Boot + Spring Kafka)
Database: PostgreSQL, each service has its own database on the same local server

================================================================
WHAT THIS IS
================================================================

An online auction system. Sellers create auctions with a starting price and
a duration. Buyers place bids. When two people bid the same amount at the
same time, the database guarantees only one of them wins (no lost update).
When an auction's time runs out, it closes automatically, the winner gets
charged, and both the winner and the seller get notified.

4 services:
  1. auction-service (port 5001)     - DB: auction_db              - creates auctions, closes them on a timer
  2. bidding-service (port 5002)     - DB: bidding_db               - accepts bids, enforces consistency
  3. payment-service (port 5003)     - DB: auction_payment_db       - charges the winner
  4. notification-service (port 5004) - DB: auction_notification_db - notifies buyer/seller

Kafka topics: auction-events, bid-events, auction-payment-events

================================================================
ONE-TIME SETUP (already done, just for reference)
================================================================

Copy .env.example to .env in the project root and fill in both passwords.
For an existing database, use its current password. Keep .env local; Git ignores it.

In pgAdmin, Query Tool, substitute your password and run ONE LINE AT A TIME:
  CREATE ROLE auction_user WITH LOGIN PASSWORD '<your AUCTION_DB_PASSWORD value>';
  CREATE DATABASE auction_db OWNER auction_user;
  CREATE DATABASE bidding_db OWNER auction_user;
  CREATE DATABASE auction_payment_db OWNER auction_user;
  CREATE DATABASE auction_notification_db OWNER auction_user;

(CREATE DATABASE cannot run in the same block as other statements in Postgres.)

Note: the first attempt accidentally reused the names "payment_db" and
"notification_db", which already existed from a different assignment (Task 6)
owned by a different role (eda_user). That's why this project uses the
prefixed names auction_payment_db / auction_notification_db instead - to keep
the two projects' data completely separate. This is itself a good real-world
example of why naming things carefully matters in a multi-service system.

================================================================
HOW TO RUN (for defense)
================================================================

0. Make sure MongoDB is running (installed via Homebrew, used only by
   auction-service for the item catalog / document-model demo):
   brew services start mongodb-community@7.0
   (if already running, nothing to do - check with: brew services list)

1. Make sure Docker Desktop is running, then start Kafka (reused from Task 6):
   docker start eda-kafka
   (topics already exist; if not, create them:
    docker exec eda-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic auction-events --bootstrap-server localhost:9092
    docker exec eda-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic bid-events --bootstrap-server localhost:9092
    docker exec eda-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic auction-payment-events --bootstrap-server localhost:9092 )

2. In each terminal tab, load the local environment from the project root:
   set -a
   . ./.env
   set +a

   Then start the desired service:
   cd auction-service       && mvn spring-boot:run
   cd bidding-service        && mvn spring-boot:run
   cd payment-service        && mvn spring-boot:run
   cd notification-service   && mvn spring-boot:run

   Wait until each prints "Started ...Application in ... seconds".

3. (Optional, for the Replication part of the defense) start the standalone
   primary + replica Postgres pair (local demo with trust authentication;
   published ports bind to 127.0.0.1):
   cd replication-demo && docker compose --env-file ../.env up -d

================================================================
DEMO SCRIPT
================================================================

1. Create an auction (1 minute duration so it closes quickly during the demo).
   Include "attributes" to also show the document model (MongoDB):
   curl -X POST http://localhost:5001/auctions \
     -H "Content-Type: application/json" \
     -d '{"title":"Vintage Camera","description":"Old film camera","category":"electronics","sellerName":"Dmitri","startingPrice":5000,"durationMinutes":1,"attributes":{"brand":"Canon","condition":"used"}}'

   Then show the catalog entry came from MongoDB, not Postgres:
   curl http://localhost:5001/auctions/{id}/catalog
   Create a second auction in a different category (e.g. "art") with totally
   different attribute fields to show the schema is per-item, not fixed.

2. Place a few bids (use the auctionId from the response above, e.g. 1):
   curl -X POST http://localhost:5002/auctions/1/bids -H "Content-Type: application/json" -d '{"bidderName":"Aigerim","amount":5500}'
   curl -X POST http://localhost:5002/auctions/1/bids -H "Content-Type: application/json" -d '{"bidderName":"Nurlan","amount":6000}'

3. THE RACE CONDITION DEMO (most important for Transactions & Consistency):
   fire two bids for the exact same amount at the same time:
   curl -X POST http://localhost:5002/auctions/1/bids -H "Content-Type: application/json" -d '{"bidderName":"Bauyrzhan","amount":6500}' &
   curl -X POST http://localhost:5002/auctions/1/bids -H "Content-Type: application/json" -d '{"bidderName":"Saltanat","amount":6500}' &
   wait
   -> exactly one of them is "accepted", the other is "rejected", because the
      SELECT ... FOR UPDATE row lock in BidService.placeBid() serializes them.

4. Wait ~1 minute for the auction to close automatically, then check the
   whole chain:
   curl http://localhost:5001/auctions/1        (status should be "closed", winning_bid/winning_bidder set)
   curl http://localhost:5003/payments           (a payment should appear)
   curl http://localhost:5004/notifications      (outbid + won + sold notifications)

5. Show partitioning (in pgAdmin or psql on bidding_db):
   SELECT tableoid::regclass AS partition, auction_id, bidder_name, amount FROM bids ORDER BY id;
   -> different auction_ids land in different partitions (bids_p0..bids_p3)
      because the table is PARTITION BY HASH (auction_id).

6. Show replication (separate demo cluster, ports 5433=primary, 5435=replica):
   psql -U postgres -h localhost -p 5433 -d postgres -c "INSERT INTO bids_demo (auction_id, bidder_name, amount) VALUES (1,'demo',100);"
   psql -U postgres -h localhost -p 5435 -d postgres -c "SELECT * FROM bids_demo;"
   -> the row appears on the replica within milliseconds
   psql -U postgres -h localhost -p 5433 -d postgres -c "SELECT application_name, state, sync_state, write_lag, replay_lag FROM pg_stat_replication;"
   -> shows the replica streaming, async, with a measurable (tiny) lag
   psql -U postgres -h localhost -p 5435 -d postgres -c "INSERT INTO bids_demo (auction_id, bidder_name, amount) VALUES (1,'x',1);"
   -> fails with "cannot execute INSERT in a read-only transaction", proving
      it's a real read-only standby, not just a second copy of the data

================================================================
HOW EACH COURSE TOPIC IS COVERED (talking points for the defense)
================================================================

1) Foundations of Data-Intensive Applications
   The system is split into 4 independently deployable services, each with
   its own database, communicating only through events. This gives
   reliability (a crashed service doesn't take others down, Kafka holds
   events until the consumer comes back), scalability (bidding-service, the
   write-heavy part, can be scaled independently of the others), and
   maintainability (a new consumer, e.g. an analytics service, could be
   added without touching existing code).

2) Data Models & Query Languages
   Two different data models are used side by side, each where it fits:

   Relational (Postgres) for everything that needs strong consistency and
   a fixed, well-known shape: auctions, auction_state, bids, payments,
   notifications. The core problem - "is this the highest bid, atomically" -
   needs row locking, which relational databases are built for. Queries use
   plain SQL through JdbcTemplate (SELECT ... FOR UPDATE, parameterized
   INSERT/UPDATE), no ORM, so every query is explicit and easy to reason
   about.

   Document (MongoDB, auction-service, CatalogItem.java/CatalogController.java)
   for each auction's category-specific attributes. A relational table can't
   cleanly hold "an iPhone has storageGb/batteryHealthPercent/color" and "a
   painting has artist/medium/widthCm/heightCm/yearPainted" without either a
   huge table full of nulls or a separate table per category that needs a
   schema migration every time a new category is added. A MongoDB document
   just stores whatever attributes map makes sense for that one item - no
   migration needed to add a new category tomorrow. Try it:
     POST /auctions with an "attributes": {...} field (see demo script)
     GET /auctions/{id}/catalog to read it back
   Postgres stays the source of truth for the price/status (where atomicity
   matters); MongoDB only holds descriptive data nobody needs to lock rows
   over.

3) Storage & Retrieval
   Indexes: idx_auctions_status and idx_auctions_category on auctions
   (fast "show me open auctions in category X"), idx_bids_auction_id on
   bids (fast "show me all bids for this auction"). These are B-tree
   indexes, Postgres's default - good for equality and range lookups,
   which is exactly the access pattern here (lookup by status/category/
   auction_id, not full-text search).

4) Encoding & Data Formats
   All events on Kafka are encoded as JSON (via Jackson's ObjectMapper).
   JSON was chosen because it is human-readable (easy to debug by printing
   the message), schema-flexible (a new optional field doesn't break old
   consumers), and has first-class support in Spring Kafka. The trade-off:
   JSON is larger on the wire and slower to parse than a binary format like
   Avro or Protobuf, which also enforce a schema contract between producer
   and consumer. For a small system like this, JSON's simplicity wins; a
   high-throughput production system would likely use Avro with a schema
   registry instead.

5) Replication
   Demonstrated with a separate Postgres primary + streaming replica pair
   (replication-demo/docker-compose.yml, ports 5433/5435). This is
   asynchronous physical (WAL-based) replication: the primary ships its
   write-ahead log to the replica, which replays it. pg_stat_replication
   shows write_lag/replay_lag in real time. The replica is read-only - it
   rejects writes - which is the point: in the real system, "bidding_db"
   is write-heavy and consistency-critical (needs the primary), while
   something like an auction listing/search page could safely read from a
   replica with a small, acceptable staleness window.

6) Partitioning
   The bids table in bidding_db is declared PARTITION BY HASH (auction_id)
   into 4 partitions (bids_p0..bids_p3). This is horizontal partitioning:
   bids for different auctions physically live in different partition
   tables, so as the number of auctions grows, no single partition becomes
   a bottleneck, and old/inactive partitions could eventually be moved to
   cheaper storage. Hash partitioning was chosen over range partitioning
   because auction_id has no natural ordering that matters for access
   patterns (unlike, say, partitioning by date) - hash gives an even
   spread across partitions.

7) Transactions
   The core consistency guarantee of the whole project: BidService.placeBid()
   runs inside a single @Transactional method that does
   "SELECT * FROM auction_state WHERE auction_id = ? FOR UPDATE" before
   deciding accept/reject. This row lock means if two bids for the same
   auction arrive at the same instant, the database itself serializes them:
   the second transaction blocks until the first commits, then re-reads the
   now-updated highest bid before deciding. This is what prevents the
   classic "lost update" race condition. It was demonstrated live in the
   demo script (step 3).

8) Distributed Systems Fundamentals
   Independent services communicating over an unreliable network (Kafka in
   between) means we had to think about: what happens if a consumer is down
   when an event is published (Kafka keeps it in the topic log, the
   consumer resumes from its last committed offset) - and we actually hit
   this for real while building the project: payment-service was
   temporarily down when an auction closed, and because its consumer group
   had never committed an offset yet, auto-offset-reset=latest meant it
   started reading only from "now" and missed that one event. That is a
   genuine, observed distributed-systems failure mode (not a contrived
   example), and the fix in a production system would be either
   auto-offset-reset=earliest for a fresh consumer group, or an idempotent
   reconciliation job that periodically checks for closed-but-unpaid
   auctions.

9) Consistency & Consensus
   Within one Postgres instance, "who won this bid" is decided with row-
   level locking (SELECT ... FOR UPDATE), which is a form of strong,
   single-node consistency - it works because there is one authoritative
   copy of auction_state. Auction Service additionally keeps its own
   eventually-consistent read-only copy of "current highest bid" (updated
   by consuming bid.placed events) purely for fast display - a deliberate
   example of using strong consistency only where it is needed (money/who
   wins) and eventual consistency elsewhere (display). If bidding_db itself
   needed to be horizontally scaled across multiple nodes, the single-row-
   lock trick would stop being enough, and the system would need a real
   consensus protocol (e.g. Raft, which is what Postgres's own synchronous
   replication and tools like Patroni use for automatic failover/leader
   election) to agree on which node's view of "current highest bid" is
   authoritative.

10) Event-Driven Architecture
    Producers (auction-service, bidding-service) publish facts in the past
    tense (auction.created, bid.placed, auction.closed, payment.completed)
    to Kafka topics; consumers react independently without knowing about
    each other. One event can have multiple independent consumers (both
    auction-service and notification-service consume bid.placed, for
    different reasons - one updates a display cache, the other sends
    outbid notifications). This is the same event-driven pattern used in
    an earlier assignment (Task 6), reused deliberately here because it is
    the right tool for "many independent things should react to the same
    business fact without being tightly coupled."

================================================================
LIKELY DEFENSE QUESTIONS AND SHORT ANSWERS
================================================================

Q: What happens if two people bid the exact same amount at the exact same
   time?
A: Only one wins. The bidding-service locks the auction's state row with
   SELECT ... FOR UPDATE inside a transaction; the second request has to
   wait for the first transaction to finish, then sees the already-updated
   price and correctly gets rejected since its bid is no longer higher.

Q: Why is "current highest bid" stored in two places (auction_db and
   bidding_db)?
A: Only bidding_db's copy is authoritative - it is the one protected by the
   row lock. auction_db's copy is a read-only, eventually-consistent cache
   kept in sync by consuming bid.placed events, used only to answer "list
   open auctions" quickly without hitting bidding-service for every read.

Q: Why Kafka instead of direct REST calls between services?
A: Direct calls would mean auction-service has to know about every
   consumer and wait for them, so one slow/down service would block
   everything. With Kafka, auction-service just publishes a fact and moves
   on; Kafka durably holds it until each independent consumer group is
   ready to read it.

Q: What did you actually observe go wrong during development that relates
   to distributed systems?
A: payment-service missed an auction.closed event because it was down when
   the event was published and its consumer group had no committed offset
   yet, combined with auto-offset-reset=latest. This is a real example of
   the "what if a consumer is down" distributed-systems failure mode from
   the lectures, not a made-up one.

Q: How would you scale this system further?
A: Partition further (more hash buckets as auction volume grows), add read
   replicas for auction_db's listing/search queries (which can tolerate
   slightly stale data), and if bidding needed to scale beyond one Postgres
   node, introduce a real consensus protocol between nodes instead of a
   single-node row lock.

================================================================
PROJECT FILES
================================================================

auction-service/, bidding-service/, payment-service/, notification-service/
   - complete Spring Boot source code and schema.sql for each service's DB
   - auction-service also connects to MongoDB (CatalogItem.java,
     CatalogController.java) for category-specific item attributes
replication-demo/
   - standalone docker-compose for the primary/replica Postgres demo
diagram/architecture.jpg
   - architecture diagram (system components, databases, Kafka topics, data flows)
