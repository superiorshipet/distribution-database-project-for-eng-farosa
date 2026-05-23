# Distributed Database System

A distributed database built with Go featuring master-slave replication, fault tolerance, and sharding.

## Architecture

```
+---------------------------------------------------+
|                   Master Node                      |
|  - Handles all writes (CREATE/INSERT/UPDATE/..)   |
|  - Broadcasts writes to all slaves                |
|  - Tracks slave health via heartbeat              |
|  - Auto-persists data to disk (JSON)              |
|  - Optional sharding by key                       |
+---------------------------------------------------+
      |                    |                    |
  TCP |                TCP |                TCP |
      v                    v                    v
+-----------+      +-----------+      +-----------+
| Slave 1   |      | Slave 2   |      | Slave 3   |
| :9001     |      | :9002     |      | :9003     |
|           |      |           |      |           |
| SELECT -> |      | SELECT -> |      | SELECT -> |
| local     |      | local     |      | local     |
|           |      |           |      |           |
| INSERT -> |      | INSERT -> |      | INSERT -> |
| master    |      | master    |      | master    |
+-----------+      +-----------+      +-----------+
```

## Features

- **Dynamic schema**: Create databases and tables at runtime with any column types
- **Full CRUD**: INSERT, SELECT, UPDATE, DELETE with optional WHERE filters
- **Replication**: Every write on master is broadcast to all connected slaves
- **Catch-up sync**: New slaves automatically receive full state on connect
- **Fault tolerance**: Slaves detect master failure; **automatic failover** promotes the highest-priority slave to master; other slaves auto-discover the promoted peer and reconnect
- **Duplicate protection**: Rows with same `id` are rejected (primary key enforcement)
- **Persistence**: Auto-saves to JSON files; restarts load previous state
- **Sharding**: Route writes by hash of a shard key to a specific slave node
- **Multi-node**: Master, any number of slaves, and remote clients
- **E-commerce seed**: Built-in seed script for demo data
- **Interactive approval**: Master prompts operator to accept/reject slave-forwarded writes (`Accept? (y/n):`)
- **Waiting indicator**: Slave shows `⏳ Waiting response from master...` when forwarding a write
- **Type coercion**: Filters match across types (`{"id":4}` matches `{"id":"4"}`)
- **Web Dashboard**: Browser-based GUI to connect, browse DBs/tables, run queries, and monitor node status

## Quick Start

### Terminal 1 — Master
```powershell
go run .\cmd\master\main.go
```

### Terminal 2 — Slave 1
```powershell
$env:SLAVE_ID="slave1"; $env:SLAVE_PORT="9001"; go run .\cmd\slave\main.go
```

### Terminal 3 — Slave 2
```powershell
$env:SLAVE_ID="slave2"; $env:SLAVE_PORT="9002"; go run .\cmd\slave\main.go
```

### Terminal 4 — Slave 3 (optional)
```powershell
$env:SLAVE_ID="slave3"; $env:SLAVE_PORT="9003"; go run .\cmd\slave\main.go
```

### Terminal 4 — Client (optional)
```powershell
go run .\cmd\client\main.go
```

### Browser — GUI Dashboard (optional)
```powershell
go run .\cmd\gui\main.go
# Open http://localhost:8080 in your browser
```

## Commands

| Command | Example | Where it runs |
|---------|---------|---------------|
| `CREATE DB` | `CREATE DB shop` | **Master only** (slaves reject) |
| `CREATE TABLE` | `CREATE TABLE shop.products (id:INT,name:STRING,price:FLOAT)` | Master directly; Slave forwards → master approval |
| `INSERT` | `INSERT shop.products {"id":1,"name":"Laptop","price":25000}` | Master directly; Slave forwards → master approval |
| `SELECT` | `SELECT shop.products` | Locally on any node |
| `SELECT with filter` | `SELECT shop.products {"id":1}` | Locally on any node (type-coercive matching) |
| `UPDATE` | `UPDATE shop.products {"id":1} {"price":24000}` | Master directly; Slave forwards → master approval |
| `DELETE` | `DELETE shop.products {"id":1}` | Master directly; Slave forwards → master approval |
| `DROP TABLE` | `DROP TABLE shop.products` | Master directly; Slave forwards → master approval |
| `DROP DB` | `DROP DB shop` | **Master only** (slaves reject) |
| `LIST DBS` | `LIST DBS` | Any node |
| `LIST TABLES` | `LIST TABLES shop` | Any node |
| `SHOW` | `SHOW shop.products` | Shows schema + row count |
| `PROMOTE` | `PROMOTE` | Slave only (take over as master) |
| `SHARD ENABLE` | `SHARD ENABLE city` | Master only (enable sharding by key) |
| `SHARD DISABLE` | `SHARD DISABLE` | Master only (revert to full replication) |
| `GUI + query` | Browser at `http://localhost:8080` | `go run .\cmd\gui\main.go` — web dashboard with SQL runner, DB browser, node status |

## Seed Data

```powershell
go run .\cmd\seed\main.go
```
Populates `ecommerce` database with customers (10), products (10), orders (8), order_items (15).

## Tests

```powershell
go test ./...          # all tests
go test ./... -v       # verbose
```

## Demo: Complete Walkthrough

### Basic CRUD
```powershell
# Terminal 1 (Master)
> CREATE DB shop
OK: database 'shop' created
> CREATE TABLE shop.customers (id:INT,name:STRING,city:STRING)
OK: table 'customers' created
> INSERT shop.customers {"id":1,"name":"Alice","city":"Cairo"}
OK: row inserted (affected: 1)
> INSERT shop.customers {"id":2,"name":"Bob","city":"Alexandria"}
OK: row inserted (affected: 1)
> SELECT shop.customers
OK:  (affected: 2)
[1] { "city": "Cairo", "id": 1, "name": "Alice" }
[2] { "city": "Alexandria", "id": 2, "name": "Bob" }
```

### Slave replication + Master Approval (Terminal 2)
```powershell
> SELECT shop.customers
(same 2 rows appear — synced from master)
> INSERT shop.customers {"id":3,"name":"Charlie","city":"Cairo"}
⏳ Waiting response from master...
# Master operator sees:
# ═══════════════════════════════════════════
#   APPROVAL REQUIRED — Slave: slave1
#   Request: INSERT shop.customers {"city":"Cairo","id":3,"name":"Charlie"}
#   Accept? (y/n): y → [ACCEPTED]
# ═══════════════════════════════════════════
OK: row inserted (affected: 1)
> DROP DB shop
FAILED: only master can drop databases
```

### Automatic failover after master failure
```powershell
# Stop master (Ctrl+C in Terminal 1)
# Terminal 2 (Slave 1 - priority 1) shows:
[WARN] Master appears to be DOWN. Initiating automatic failover...
  Slave 'slave1' is now PROMOTED to master. All operations handled locally.

# Terminal 3 (Slave 2) auto-discovers slave1 from master's peer list:
[WARN] Master appears to be DOWN. Initiating automatic failover...
  Waiting up to 3s for higher-priority slave to take over...
  Registered with promoted peer 'slave1' as new master
  Replication will continue under the new master.

# Writes on promoted slave1 replicate to all registered peers:
> INSERT shop.customers {"id":4,"name":"Diana","city":"Luxor"}
OK: row inserted (affected: 1)
> SELECT shop.customers
[1] {"city":"Cairo","id":1,"name":"Alice"}
[2] {"city":"Alexandria","id":2,"name":"Bob"}
[4] {"city":"Luxor","id":4,"name":"Diana"}

# Writes on slave2 forward to promoted slave1 and replicate back:
> INSERT shop.customers {"id":5,"name":"Eve","city":"Giza"}
OK: row inserted (affected: 1)
> SELECT shop.customers
(5 rows on both slaves — consistent)
```

## Persistence

Master auto-saves all databases as JSON files in the `data/` directory:

```
data/
├── shop.json
└── ecommerce.json
```

On restart, the master loads all `.json` files automatically. Set `$env:DATA_DIR="mydata"` to use a custom directory.

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MASTER_HOST` | localhost | Master hostname |
| `MASTER_PORT` | 9000 | Master port |
| `SLAVE_ID` | slave1 | Slave node identifier (numeric suffix = priority) |
| `SLAVE_HOST` | localhost | Slave hostname |
| `SLAVE_PORT` | 9001 | Slave port |
| `SLAVE_PEERS` | (optional) | Fallback peer list: `id1:host1:port1,id2:host2:port2` |
| `DATA_DIR` | data | Persistence directory (master only) |
| `GUI_PORT` | 8080 | Web dashboard HTTP port (`go run .\cmd\gui\main.go`) |
| `PROMOTED_HOST` | (optional) | Address of promoted slave for master comeback: `192.168.1.19:9001` |

## Sharding Demo

1. Start master + 2 slaves
2. Insert data normally (broadcast to all slaves)
3. `SHARD ENABLE city` — subsequent INSERTs routed by city hash
4. `SHOW ecommerce.customers` — shows sharding status
5. `SHARD DISABLE` — revert to full replication
