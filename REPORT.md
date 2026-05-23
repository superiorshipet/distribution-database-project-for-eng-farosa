# Final Report — Distributed Database System

## 1. Architecture Overview

The system follows a **Master-Slave** architecture with one master node and multiple slave nodes communicating over TCP. Each node runs as an independent Go process and can be started on the same machine (different ports) or across a network.

### Node Roles

**Master Node:**
- Accepts client connections via TCP (port 9000 by default)
- Processes all write operations (CREATE, INSERT, UPDATE, DELETE, DROP)
- Broadcasts every write to all connected slaves for replication
- **Interactive approval**: When a slave forwards a write request, the master prompts the operator with `Accept? (y/n):`. The operator can accept (`[ACCEPTED]`) or reject (`[REJECTED]`) the request.
- Runs a heartbeat checker every 5 seconds to detect slave failures
- Persists all databases to disk as JSON files in the `data/` directory
- Supports optional sharding — routing INSERTs by hash of a shard key

**Slave Node:**
- Connects to master on startup and registers itself
- Maintains a full local replica of all data received via replication messages
- Handles SELECT queries **locally** without contacting the master
- Forwards write operations (INSERT, UPDATE, DELETE, etc.) to the master, displaying `⏳ Waiting response from master...`
- Rejects CREATE DB and DROP DB unless promoted
- Runs a health checker that pings the master every 10 seconds
- Supports `PROMOTE` command to take over as master if the original master fails

**Client:**
- Standalone CLI that connects to the master over TCP
- Same command interface as the master's built-in CLI
- Can run from any machine on the network

**Slave CLI:**
- Full command set: CREATE, INSERT, SELECT, UPDATE, DELETE, DROP TABLE
- SELECT queries executed locally from the slave's replicated storage
- Write commands forwarded to the master via a dedicated TCP client connection
- CREATE DB and DROP DB rejected unless the slave is promoted
- `PROMOTE` command to take over as master during failover

**Remote Client (cmd/client):**
- Standalone executable connecting to the master over TCP
- Same interface as the master's built-in CLI
- Useful for remote administration or integration with other tools

**Seed Data (cmd/seed):**
- Populates an `ecommerce` database with 10 customers, 10 products, 8 orders, and 15 order_items
- Demonstrates the e-commerce schema across all nodes
- Data is replicated to all slaves automatically

### Communication Protocol

All inter-node communication uses **JSON over TCP**. Messages are serialized as `QueryMessage` structs containing:
- Message type (CREATE_DB, INSERT, SELECT, REPLICATE, HEARTBEAT, etc.)
- Database and table names
- Column definitions, row data, filters, updates
- An `IsReplication` flag to distinguish replication traffic from client requests
- A `ForwardedBy` field that identifies which slave forwarded a request to the master (used by the approval system)

Each message gets a JSON-encoded response (`QueryResponse`) with success status, message, error, rows, and affected count.

## 2. Design Choices

### Language: Go (Golang)
Go was chosen for its excellent standard library support for networking (`net` package), concurrency (goroutines), and simplicity. The `encoding/json` package made implementing the wire protocol straightforward.

### In-Memory Storage with Disk Persistence
Data is stored in-memory using Go maps for fast access:
- `map[string]*Database` — database name to database
- `map[string]*Table` — table name to table
- `[]Row` — slice of rows per table

Persistence is handled by serializing each database to a JSON file on every write. On startup, the master loads all `.json` files from the data directory.

### JSON Over TCP vs HTTP
We chose raw TCP instead of HTTP for simplicity and lower overhead. A simple JSON-based protocol gives us:
- Easy debugging (messages are human-readable)
- Language-agnostic wire format
- No HTTP framework dependency

### Replication Strategy
**Synchronous broadcast**: Every write on the master is immediately sent to all connected slaves. If a slave is unreachable, it's marked as disconnected and writes continue to other slaves. This gives us **eventual consistency** — when the slave reconnects, it receives a full state sync.

### Fault Tolerance
- **Master → Slave monitoring**: Master pings all slaves every 5 seconds. Failed slaves are marked offline.
- **Slave → Master monitoring**: Slave pings master every 10 seconds. If the master is unreachable, the slave prints a warning and rejects writes with "FAILED: master is down"
- **Automatic failover**: When master is down, the highest-priority slave (smallest ID number) promotes itself immediately. Other slaves auto-discover the promoted peer via the peer list received during master registration (no manual `SLAVE_PEERS` config needed). Lower-priority slaves never self-promote — they keep retrying registration to prevent split-brain. Replication continues under the new master.
- **Peer discovery**: When a slave registers with the master, the master returns the list of all other registered slaves in the response. This peer list is stored (`knownPeers`) and used during failover to find the promoted slave.
- **Duplicate prevention**: `syncStateToPeer` drops existing databases on the target before re-syncing, preventing row duplication when a slave re-registers with the promoted master.
- **Manual override**: The `PROMOTE` command still works as a manual fallback.

## 3. Implementation Details

### Persistence (`internal/storage/engine.go — Save/Load`)
- On every successful write, the master serializes each database to `data/<dbname>.json`
- Uses `json.MarshalIndent` for human-readable output
- On startup, `Load()` reads all `.json` files from the data directory
- This ensures data survives process restarts without a traditional database engine

### Storage Engine (`internal/storage/engine.go`)
The core storage engine provides thread-safe CRUD operations protected by `sync.RWMutex`:
- Read operations (SELECT, LIST) use `RLock` for concurrent reads
- Write operations (INSERT, UPDATE, DELETE) use `Lock` for exclusive access
- Dynamic schema: tables are created at runtime with user-defined columns
- WHERE filtering: exact-match filters on any column with type coercion via `valuesMatch()`

### Interactive Approval System (`cmd/master/main.go`)
When the master receives a forwarded request (detected via a non-empty `ForwardedBy` field):
1. It prints an `APPROVAL REQUIRED` banner showing the slave ID, request type, DB, table, and data
2. The operator is prompted `Accept? (y/n):` on the same stdin as the CLI
3. If accepted, the request is processed normally and broadcast to all slaves; the slave receives `OK`
4. If rejected, the slave receives `FAILED: request rejected by master operator`
5. Direct client requests are processed immediately without approval

### Protocol Layer (`internal/protocol/`)
Three components handle networking:
- `codec.go` — JSON encode/decode for messages and responses
- `server.go` — TCP server that accepts connections and dispatches to a handler function
- `client.go` — TCP client for connecting to remote nodes

### Replication (`internal/replication/replicator.go`)
- Manages a map of connected slaves
- `Broadcast()` sends a write to all connected slaves concurrently (goroutine per slave)
- `SendTo()` sends to a specific slave (used by sharding)
- `StartHeartbeatChecker()` periodically pings slaves

### Sharding (`internal/shard/shard.go`)
- Uses FNV-1a hash of the shard key value to select a target slave
- Enabled/disabled at runtime via `SHARD ENABLE <key>` / `SHARD DISABLE`
- When enabled, INSERTs are routed to one slave instead of broadcast to all

### Query Handler (`internal/query/handler.go`)
- Maps message types to storage engine operations
- Handles CREATE DB/TABLE, DROP DB/TABLE, INSERT, SELECT, UPDATE, DELETE
- Returns structured responses with success status and affected row counts

## 4. Challenges Faced

**1. Catch-up replication for late-joining slaves:**
When a slave starts after the master already has data, it had nothing. We solved this by implementing `syncStateToSlave()` that sends all existing databases, tables, and rows as replication messages when a slave registers.

**2. Distinguishing replication traffic from client traffic:**
Initially the broadcast changed the message type to `REPLICATE`, but the query handler didn't recognize it. We switched to an `IsReplication` boolean flag that preserves the original message type, allowing the same handler code to process both client and replication requests.

**3. Thread safety across concurrent network connections:**
Multiple slaves, clients, and the heartbeat checker all access shared state concurrently. Using `sync.RWMutex` with careful lock granularity (read vs write locks) ensured correctness without sacrificing performance.

**4. Slave forwarding vs local execution:**
Architecting the slave to handle SELECTs locally while forwarding writes to the master required the slave to maintain its own query handler and a client connection to the master simultaneously.

**5. Stdin sharing between CLI and approval prompt:**
The master's built-in CLI reads from stdin via `bufio.Scanner`, while the approval handler for slave-forwarded requests also needs stdin. Using separate buffered readers caused conflicts (interleaved reads, lost data). We solved this with a single stdin reader goroutine that reads lines into a channel, and both the CLI loop and the approval handler read from this shared channel via `select`.

**6. Duplicate replication when slaves re-register after failover:**
When slave2 registered with promoted slave1, `syncStateToPeer` sent all existing rows on top of what slave2 already had from the original master, causing duplicate rows. We fixed this by having `syncStateToPeer` DROP the existing database on the target slave before recreating it, ensuring a clean slate.

**7. Split-brain during automatic failover:**
Without careful coordination, multiple slaves could promote themselves simultaneously, creating conflicting "masters." We solved this by making lower-priority slaves never self-promote—they keep retrying registration with higher-priority peers indefinitely or until the master comes back.

**8. Type coercion in WHERE filters:**
JSON unmarshaling can produce `float64` for numbers and `string` for quoted values. A query like `SELECT shop.products {"id":4}` would fail to match `{"id":"4"}` because types differed. We implemented `valuesMatch()` that converts both sides to `string` and `float64` for comparison, allowing flexible cross-type matching in filters.

## 5. How Replication Works

1. A client sends `INSERT` to the master (or to a slave, which forwards it)
2. The master processes the INSERT on its local storage engine
3. On success, the master sets `IsReplication = true` and broadcasts the message to all connected slaves
4. Each slave receives the message, sees `IsReplication = true`, and applies it locally
5. The master also auto-saves the state to disk
6. New slaves that connect later receive the full state via `syncStateToSlave()`

## 6. How Fault Tolerance Works

**Heartbeat mechanism:**
- Master maintains a timer that pings each slave every 5 seconds
- If a slave doesn't respond, it's marked as `Connected = false`
- Failed slaves are skipped during broadcasts

**Master failure detection:**
- Each slave runs a goroutine that sends a heartbeat to the master every 10 seconds
- If the master is unreachable, the slave prints a warning and rejects writes with "FAILED: master is down"

**Manual failover:**
- A user can type `PROMOTE` on a slave's CLI
- The slave starts handling all operations locally
- DROP DB becomes available on the promoted slave
- The slave stops forwarding writes to the (dead) master

**Automatic failover:**
- Each slave has a priority based on its numeric ID suffix (e.g., `slave1` = priority 1)
- When master is detected as down, each slave initiates failover:
  - Priority 1 promotes immediately
  - Lower priorities wait `(priority-1)*3` seconds, checking every 500ms if a higher-priority peer has promoted
  - If a promoted peer is found, the slave registers with it and continues as a regular slave under the new master
  - If no promoted peer is found after the delay, the slave promotes itself
- The `SLAVE_PEERS` environment variable lists other slaves as `id:host:port` for peer discovery
- The promoted slave handles registrations, broadcasts writes to connected peers, and syncs state to newly registered peers

## 7. Conclusion

This project demonstrates a working distributed database system with:
- Dynamic schema creation
- Full CRUD operations across multiple nodes
- Master-slave replication with automatic catch-up
- Fault tolerance with heartbeat monitoring
- Automatic failover with peer discovery (no manual config)
- Duplicate key prevention (primary key on `id`)
- Manual failover capability (`PROMOTE` command)
- Optional sharding for distributed data placement
- Persistence across restarts

The system is functional, testable, and includes a **web-based GUI dashboard** (`cmd/gui/`) that provides a browser interface for connecting to the master, browsing databases/tables, running queries with formatted table results, and monitoring node connectivity status.
