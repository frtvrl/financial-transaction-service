# Financial Transaction Service

[![Java 25](https://github.com/frtvrl/financial-transaction-service/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/frtvrl/financial-transaction-service/actions/workflows/verify.yml)

What happens if a client retries a transfer after losing the HTTP response? This Spring Boot API returns the original receipt, debits the sender once and stores a Kafka event alongside the transfer in PostgreSQL. The accounts are fictional and amounts are integer kuruş (TRY).

## Try a lost-response retry

Use JDK 25, Docker and a Bash shell. Maven Wrapper is included. Tests start an embedded Kafka broker and create a randomly named database schema.

Start a disposable PostgreSQL 17 instance on the loopback interface. The password below is for this local example only.

```bash
docker run -d --rm --name ledger-db -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=demo postgres:17
# Wait until this reports "accepting connections"
docker exec ledger-db pg_isready -U postgres
export DB_URL=jdbc:postgresql://127.0.0.1:55432/postgres DB_USER=postgres DB_PASSWORD=demo
export TEST_DATABASE_URL="$DB_URL" TEST_DATABASE_USER="$DB_USER" TEST_DATABASE_PASSWORD="$DB_PASSWORD"
./mvnw -B clean verify
```

Start the API in the same shell. Startup creates the tables defined in [schema.sql](src/main/resources/schema.sql).

```bash
java -jar target/financial-transaction-service-1.0.0-SNAPSHOT.jar
```

In a second terminal at the repository root, seed two accounts and run the same request twice.

```bash
docker exec -i ledger-db psql -U postgres < demo.sql
for i in 1 2; do
  curl -sS http://127.0.0.1:8080/transfers \
    -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
    -d '{"sender":1,"recipient":2,"amountMinor":1250}'
  echo
done
docker exec ledger-db psql -U postgres -c 'SELECT * FROM account ORDER BY id' -c 'TABLE outbox'
```

Both HTTP 200 responses contain the same UUID. Starting from 10,000 and 0, the balances are now 8,750 and 1,250. There is one pending event. Change the amount and reuse the key to get HTTP 409. Invalid keys, fractional amounts and non-positive amounts return 400.

## Follow a request

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant DB as PostgreSQL
    participant Relay
    participant Kafka
    Client->>API: POST /transfers with key
    API->>DB: Lock key and look up receipt
    alt Previously committed
        DB-->>API: Receipt for payload comparison
    else New transfer
        API->>DB: Lock accounts in ID order
        API->>DB: Commit balances, receipt and outbox
    end
    API-->>Client: Receipt or conflict
    Relay->>DB: Claim a pending row
    Relay->>Kafka: Publish using event ID
    Kafka-->>Relay: Acknowledge
    Relay->>DB: Mark published and commit
```

- [Ledger](src/main/java/com/vural/ledger/Ledger.java) uses a transaction-scoped advisory lock per key and a full-key unique constraint. At READ COMMITTED the next statement sees the prior writer's commit. A hash collision adds contention. Both directions lock accounts in ascending order before updating balances.
- A failed request leaves no receipt. The [integration suite](src/test/java/com/vural/ledger/LedgerTest.java) forces a late outbox failure, retries it, races two spenders and checks the HTTP-to-Kafka payload.
- [OutboxRelay](src/main/java/com/vural/ledger/OutboxRelay.java) uses SKIP LOCKED so workers can claim different rows. The scheduler is off by default. To drain pending events, create topic `transfers.v1` on a local broker, restart the same JAR with `--relay.enabled=true --spring.kafka.bootstrap-servers=localhost:9092`, then inspect `published_at`.

A crash between broker acknowledgement and database commit can duplicate a delivery. Consumers should deduplicate on `eventId`. The worker holds a row lock while waiting for Kafka and retries pending rows on subsequent ticks. A persistently failing row can stall one worker. A production design would need a retry policy, monitoring, authorization, tenant-scoped keys and reconciliation. This local example has no authentication or connection to real payment systems.

Stop the API with Ctrl+C, then run `docker stop ledger-db` to discard the example database.
