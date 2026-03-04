# Redpanda Connect — MySQL CDC Example

Streams `INSERT`, `UPDATE`, and `DELETE` changes from a MySQL `orders` table using the Redpanda Connect `mysql_cdc` input.

---

## MySQL CDC Connector Architecture

### Overview

The connector uses MySQL's **binary log (binlog)** replication protocol. Redpanda Connect registers itself as a MySQL replica, receives the same row-change events a real replica would, and converts them into pipeline messages.

---

### Core Components

```mermaid
graph TB
    subgraph MySQL["MySQL Server"]
        BL["Binlog
        (ROW format)"]
        TB2["orders table"]
    end

    subgraph Input["mysql_cdc input"]
        direction TB
        SN["Snapshot
        stream_snapshot: true"]
        BS["Binlog Streamer
        go-mysql canal"]
        MA["Message Assembler schema conversion"]
        CP["Checkpoint Cache
        file / redis / ..."]
    end

    subgraph Pipeline["Redpanda Connect Pipeline"]
        PR["Processors
        Bloblang mapping"]
        OUT["Output Sink
        stdout / kafka / ..."]
    end

    TB2 -->|"SELECT
    primary key pagination"| SN
    SN -->|"binlog position
    at snapshot start"| BS
    BL -->|"BinlogEvent
    WriteRows / UpdateRows / DeleteRows"| BS
    BS -->|"row data +
    @operation metadata"| MA
    MA -->|"service.Message"| PR
    PR --> OUT
    OUT -->|"ACK"| CP
    CP -->|"resume position
    on restart"| BS
    SN -->|"store checkpoint
    after snapshot"| CP
```

---

### 1. Replication Protocol

The connector uses the `go-mysql-org/go-mysql` library (`mysql-canal`) to register with MySQL as a **replication replica**:

- Opens a TCP connection to MySQL using the DSN
- Sends a `COM_REGISTER_SLAVE` command with the configured `server-id`
- Requests the binlog stream from a specific position (or latest)
- Receives `BinlogEvent` frames in real time — the same protocol a real MySQL replica uses

This is why `REPLICATION SLAVE` and `REPLICATION CLIENT` grants are required.

---

### 2. Snapshot

When `stream_snapshot: true`, before reading the binlog the connector takes a **consistent snapshot**:

```
1. FLUSH TABLES WITH READ LOCK         ← prevents writes during position capture
2. START TRANSACTION WITH CONSISTENT   ← freezes a consistent view of all data
   SNAPSHOT
3. SHOW MASTER STATUS                  ← records binlog file + position
4. UNLOCK TABLES                       ← releases lock immediately
5. SELECT (primary key pagination)     ← reads rows in batches via the open transaction
6. COMMIT                              ← closes snapshot transaction
7. Connect binlog streamer at the      ← catches up any changes during snapshot
   recorded position
```

Rows from the SELECT are emitted with `@operation = "read"`. The transaction uses `REPEATABLE READ` isolation so the snapshot is consistent even as writes continue after the unlock.

---

### 3. Binlog Streamer

After the snapshot (or immediately if `stream_snapshot: false`), the connector streams binlog events:

| Binlog Event | Maps to `@operation` |
|---|---|
| `WriteRowsEvent` | `insert` |
| `UpdateRowsEvent` | `update` |
| `DeleteRowsEvent` | `delete` |

Each event contains the full before/after row image (requires `binlog_row_image=FULL`) which the connector converts to a structured message using the column schema.

---

### 4. Schema Conversion

MySQL column types are mapped to Bloblang/Go types:

| MySQL type | Output type |
|---|---|
| `INT`, `BIGINT` | `int64` |
| `VARCHAR`, `TEXT` | `string` |
| `DECIMAL` | `string` (preserves precision) |
| `DATETIME`, `TIMESTAMP` | Unix timestamp (`int64`) |
| `BINARY`, `BLOB` | `[]byte` |
| `JSON` | `any` (parsed) |
| `ENUM` | `string` |
| `SET` | `[]string` |

---

### 5. Checkpoint

The connector periodically writes the current **binlog file + position** to the configured cache (file, Redis, etc.). On restart:

- If a checkpoint exists → resume from that position (no re-snapshot)
- If no checkpoint exists and `stream_snapshot: true` → run full snapshot
- If no checkpoint exists and `stream_snapshot: false` → start from latest binlog position

This enables exactly-once resume semantics after a crash or restart.

---

### 6. Batching and Back-pressure

Messages are accumulated into batches controlled by `batching.count` and `batching.period`. The `checkpoint_limit` setting caps how many unacknowledged messages can be in-flight before the connector pauses reading — this prevents memory exhaustion under a slow downstream sink.

---

### Data Flow Summary

```
MySQL binlog  ──▶  go-mysql canal  ──▶  BinlogEvent
                                              │
                                    schema conversion
                                              │
                                    service.Message {
                                      payload: row data
                                      meta @operation
                                      meta @table
                                      meta @binlog_position
                                      meta @schema
                                    }
                                              │
                                    batching policy
                                              │
                                    pipeline processors
                                              │
                                    output sink
                                              │
                                    ACK ──▶ checkpoint written
```

---

## Project Structure

```
.
├── README.md
├── .gitignore
├── .env.example                  # Environment variable template (copy to .env)
├── .env                          # Local credentials (git-ignored)
├── compose/
│   └── docker-compose.yaml       # MySQL 8 with binlog enabled
└── rpcn_cfg/
    ├── mysql_orders_cdc_snapshot.yaml    # Pipeline: snapshot existing rows
    ├── mysql_orders_cdc_changesonly.yaml # Pipeline: stream live changes only
    └── initdb/
        ├── 01_grants.sql                 # Replication privileges for cdc_user
        └── 02_orders.sql                 # orders table + seed data
```

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and Docker Compose
- [rpk](https://docs.redpanda.com/current/get-started/rpk-install/) with Redpanda Connect installed

```bash
rpk connect install
```

> **Note:** `mysql_cdc` requires a Redpanda Enterprise license. A 30-day free trial is available at [redpanda.com](https://www.redpanda.com).

---

## Quick Start

### 1. Configure environment variables

```bash
cp .env.example .env
```

Edit `.env` and fill in the values:

| Variable | Description |
|---|---|
| `MYSQL_ROOT_PASSWORD` | Password for the MySQL `root` user |
| `MYSQL_DATABASE` | Database name to create and use |
| `MYSQL_USER` | Application/CDC user name |
| `MYSQL_PASSWORD` | Password for the application/CDC user |

> `.env` lives at the project root, is git-ignored, and must never be committed.

### 2. Start MySQL

```bash
docker compose -f compose/docker-compose.yaml --env-file .env up -d
```

Wait for MySQL to be healthy (usually 20–30 seconds):

```bash
docker compose -f compose/docker-compose.yaml --env-file .env ps
# mysql_cdc   ...   healthy
```

You can also watch the logs:

```bash
docker compose -f compose/docker-compose.yaml --env-file .env logs -f mysql
```

### 3. Grant replication permissions

The file `rpcn_cfg/initdb/01_grants.sql` is executed automatically by Docker on first startup and grants the required privileges to the CDC user:

```sql
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc_user'@'%';
GRANT RELOAD ON *.* TO 'cdc_user'@'%';
GRANT FLUSH_TABLES ON *.* TO 'cdc_user'@'%';
FLUSH PRIVILEGES;
```

To verify the grants were applied:

```bash
source .env
docker exec -it mysql_cdc mysql -u root -p$MYSQL_ROOT_PASSWORD -e \
  "SHOW GRANTS FOR '$MYSQL_USER'@'%';"
```

> If you are connecting to an existing MySQL instance instead of the Docker setup, run `01_grants.sql` manually before starting the pipeline.

### 5. Verify the seed data

```bash
source .env
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e "SELECT * FROM orders;"
```

### 6. Run the pipeline

```bash
# Load env vars so the pipeline can interpolate ${MYSQL_USER} etc.
set -a && source .env && set +a

rpk connect run rpcn_cfg/mysql_orders_cdc_snapshot.yaml
```

> **Snapshot mode note:** This pipeline reads the current state of the `orders` table at startup and emits each existing row as a message with `@operation == "read"`. It does **not** stream ongoing changes (INSERTs, UPDATEs, DELETEs) made after the snapshot completes. Once all rows have been emitted the pipeline stops producing messages.
>
> To re-run the snapshot, clear the checkpoint cache first:
> ```bash
> rm -rf ./rpcn_mysql_checkpoints
> ```

---

## Demo: Snapshot Mode

### How snapshot mode works

When `stream_snapshot: true` is set, Redpanda Connect connects to MySQL and captures the full table state using the following sequence:

1. Executes `FLUSH TABLES WITH READ LOCK` to flush any outstanding updates to disk and lock the tables.
2. Runs `START TRANSACTION WITH CONSISTENT SNAPSHOT` to open a transaction with a consistent view of all data, capturing the database state at that exact moment.
3. Reads the current binlog position.
4. Runs `UNLOCK TABLES` to release the lock.
5. Preserves the transaction for data integrity throughout the snapshot read.

> If the pipeline restarts during this process, the snapshot must start from scratch — the binlog position is only stored in `checkpoint_cache` after the snapshot completes successfully.

After the lock is released, Redpanda Connect extracts data from each table in two stages:

1. Finds the primary keys of the table.
2. Selects rows ordered by primary key in batches (controlled by `snapshot_max_batch_size`).

Once all rows are emitted, the pipeline uses the stored binlog position to catch up with any changes that occurred **during** snapshot processing, then goes silent — it does not continue streaming new changes.

### Step 1 — Start the snapshot pipeline

```bash
set -a && source .env && set +a
rpk connect run rpcn_cfg/mysql_orders_cdc_snapshot.yaml
```

You should see 10 messages printed to stdout — one per row already in the `orders` table. Each message has `"operation": "read"` in the `cdc_metadata` section:

```json
{
  "cdc_metadata": { "operation": "read", "table": "orders", "binlog_position": "" },
  "orders": { "id": 1, "customer": "Alice Johnson", "product": "Laptop Pro 15", ... }
}
```

Once all 10 rows are emitted the pipeline goes silent — no more messages appear.

### Step 2 — Make live changes and observe output

Open a second terminal and insert or update a row while the pipeline is running:

```bash
source .env

docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "INSERT INTO orders (customer, product, quantity, unit_price, status) \
   VALUES ('Snapshot Test', 'New Product', 1, 19.99, 'pending');"

docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "UPDATE orders SET status = 'shipped' WHERE id = 1;"
```

Switch back to the first terminal — **new messages appear** with `"operation": "insert"` and `"operation": "update"`. After the snapshot completes, the pipeline uses the stored binlog position to catch up with all changes that occurred during and after snapshot processing and continues streaming them.

### Step 3 — Restart the pipeline and confirm no re-snapshot

Stop the pipeline (`Ctrl+C`) and start it again:

```bash
rpk connect run rpcn_cfg/mysql_orders_cdc_snapshot.yaml
```

The pipeline reads the binlog position stored in `checkpoint_cache` and resumes streaming from that point — **it does not re-emit the full table snapshot**. Only changes that happened after the last checkpoint are produced.

> To force a full re-snapshot, clear the checkpoint cache first:
> ```bash
> rm -rf ./rpcn_mysql_checkpoints
> ```

> To stream live changes without an initial snapshot, use `mysql_orders_cdc_changesonly.yaml` — see the **Configuration** section below.

---

## Demo: Streaming Mode (Changes Only)

### How streaming mode works

When `stream_snapshot: false` is set, Redpanda Connect connects to MySQL and starts processing data changes from the **latest binlog position** — no existing rows are read. If the pipeline restarts, Redpanda Connect resumes processing from the last binlog position written to `checkpoint_cache`, so no changes are missed or duplicated.

### Step 1 — Start the changes-only pipeline

```bash
set -a && source .env && set +a
rpk connect run rpcn_cfg/mysql_orders_cdc_changesonly.yaml
```

The pipeline connects and waits silently — **no messages appear yet** because it only reacts to changes made after startup. Existing rows in the `orders` table are not emitted.

### Step 2 — Make live changes and observe output

Open a second terminal and run some DML statements:

```bash
source .env

# Insert a new order
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "INSERT INTO orders (customer, product, quantity, unit_price, status) \
   VALUES ('Stream Test', 'New Product', 1, 49.99, 'pending');"

# Update an existing order
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "UPDATE orders SET status = 'shipped' WHERE id = 1;"

# Delete an order
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "DELETE FROM orders WHERE id = 2;"
```

Switch back to the first terminal — each DML statement produces a message immediately with the corresponding operation in `cdc_metadata`:

```json
{ "cdc_metadata": { "operation": "insert", "table": "orders", "binlog_position": "mysql-bin.000001/1234" }, "orders": { ... } }
{ "cdc_metadata": { "operation": "update", "table": "orders", "binlog_position": "mysql-bin.000001/1456" }, "orders": { ... } }
{ "cdc_metadata": { "operation": "delete", "table": "orders", "binlog_position": "mysql-bin.000001/1678" }, "orders": { ... } }
```

### Step 3 — Restart the pipeline and confirm resume from checkpoint

Stop the pipeline (`Ctrl+C`), make another change, then restart:

```bash
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "INSERT INTO orders (customer, product, quantity, unit_price, status) \
   VALUES ('Resume Test', 'Another Product', 2, 99.99, 'pending');"

rpk connect run rpcn_cfg/mysql_orders_cdc_changesonly.yaml
```

The pipeline reads the last binlog position from `checkpoint_cache` and immediately emits the change made while it was stopped — **no changes are lost**.

---

## Trigger CDC Events

Open a second terminal and run DML statements to generate change events:

```bash
source .env

# Insert a new order
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "INSERT INTO orders (customer, product, quantity, unit_price, status) \
   VALUES ('Test User', 'Test Product', 1, 9.99, 'pending');"

# Update an order
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "UPDATE orders SET status = 'shipped' WHERE id = 1;"

# Delete an order
docker exec -it mysql_cdc mysql -u $MYSQL_USER -p$MYSQL_PASSWORD $MYSQL_DATABASE -e \
  "DELETE FROM orders WHERE id = 1;"
```

Each operation produces a message in the pipeline with an `@operation` metadata field set to `insert`, `update`, or `delete`.

---

## Configuration

| File | Purpose |
|---|---|
| `compose/docker-compose.yaml` | MySQL 8.0 with all binlog flags required by `mysql_cdc` |
| `rpcn_cfg/mysql_orders_cdc_snapshot.yaml` | Pipeline: reads existing rows as snapshot, no live changes |
| `rpcn_cfg/mysql_orders_cdc_changesonly.yaml` | Pipeline: streams live INSERT/UPDATE/DELETE only |
| `initdb/01_grants.sql` | Grants `REPLICATION SLAVE` and `REPLICATION CLIENT` to `cdc_user` |
| `initdb/02_orders.sql` | Creates the `orders` table and inserts 10 sample rows |

### MySQL binlog settings

| Flag | Value | Reason |
|---|---|---|
| `--server-id` | `1` | Required replication identity |
| `--log-bin` | `mysql-bin` | Enables binary logging |
| `--binlog-format` | `ROW` | Row-level events required by CDC |
| `--binlog-row-image` | `FULL` | Captures full before/after row images |
| `--log-slave-updates` | `ON` | Required for replica chaining |

### Environment variables

All credentials are stored in `.env` at the project root (git-ignored). Use `.env.example` as a template.

| Variable | Used in | Description |
|---|---|---|
| `MYSQL_ROOT_PASSWORD` | `docker-compose.yaml` | MySQL root password |
| `MYSQL_DATABASE` | `docker-compose.yaml`, `mysql_orders_cdc_snapshot.yaml` | Database name |
| `MYSQL_USER` | `docker-compose.yaml`, `mysql_orders_cdc_snapshot.yaml` | CDC user name |
| `MYSQL_PASSWORD` | `docker-compose.yaml`, `mysql_orders_cdc_snapshot.yaml` | CDC user password |

Edit `mysql_orders_cdc_snapshot.yaml` to change the host, port, or output destination.

---

## Stop and Clean Up

```bash
# Stop containers (keeps the volume)
docker compose -f compose/docker-compose.yaml --env-file .env down

# Stop and remove all data
docker compose -f compose/docker-compose.yaml --env-file .env down -v
```
