# How to Run — Distributed Database Project

## Table of Contents

- [Node Roles](#node-roles)
- [Prerequisites](#prerequisites)
- [Quick Start (4 Terminals)](#quick-start-4-terminals)
  - [Terminal 1 — Master Node](#terminal-1--master-node)
  - [Terminal 2 — Slave 1](#terminal-2--slave-1)
  - [Terminal 3 — Slave 2](#terminal-3--slave-2)
  - [Terminal 4 — Remote Client](#terminal-4--remote-client)
  - [Startup Sequence](#startup-sequence)
- [Multi-Machine Setup](#multi-machine-setup)
  - [Master Laptop](#master-laptop)
  - [Teammate Slaves](#teammate-slaves)
  - [Remote Client](#remote-client)
  - [Firewall](#firewall)
- [Architecture](#architecture)
- [CLI Commands](#cli-commands)
- [Seed E-Commerce Data](#seed-e-commerce-data)
  - [Steps](#steps)
  - [Schema](#schema)
- [Operation Flows](#operation-flows)
  - [Normal Read/Write](#normal-readwrite-client--master)
  - [Slave Forwarding + Master Approval](#slave-forwarding--master-approval)
- [Demo Walkthrough](#demo-walkthrough)
  - [1. Basic CRUD](#1-basic-crud)
  - [2. Slave Forwarding + Master Approval](#2-slave-forwarding--master-approval)
  - [3. Rejected Request](#3-rejected-request)
  - [4. Sharding Demo](#4-sharding-demo)
   - [5. PROMOTE After Master Failure](#5-automatic-failover-after-master-failure)
   - [6. Web GUI Dashboard](#6-web-gui-dashboard-demo)
- [All Scenarios](#all-scenarios)
   - [A: Normal Operation](#scenario-a-normal-operation)
   - [B: Slave Disconnects](#scenario-b-slave-disconnects)
   - [C: Master Fails](#scenario-c-master-fails-crash--ctrlc)
   - [D: Master Comeback](#scenario-d-master-restarts-after-failure-comeback)
   - [E: Sharding Enabled](#scenario-e-sharding-enabled)
   - [F: Client Only](#scenario-f-client-only)
   - [G: Seed Data](#scenario-g-seed-data)
   - [H: Master Approval](#scenario-h-master-approval-of-slave-forwarded-writes)
   - [I: Persistence / Restart](#scenario-i-persistence--restart)
   - [J: Duplicate ID Rejection](#scenario-j-duplicate-id-rejection)
   - [K: Cascading Failover](#scenario-k-cascading-failover)
   - [L: Slaves Start Before Master](#scenario-l-slaves-start-before-master)
   - [M: Manual PROMOTE](#scenario-m-manual-promote)
- [Command Summary by Node](#command-summary-by-node)
- [Persistence](#persistence)
- [Run Tests](#run-tests)
- [Web GUI Dashboard](#web-gui-dashboard)
- [Build Binaries](#build-binaries)
- [Environment Variables](#environment-variables)

---

## Node Roles

- **Master** — Handles all writes (CREATE/INSERT/UPDATE/DELETE/DROP DB), broadcasts changes to slaves, tracks slave health via heartbeat. Auto-persists data to disk. Supports sharding. **Prompts for approval** when a slave forwards a write request.
- **Slave** — Replica node. SELECT/SHOW/LIST handled **locally**. INSERT/UPDATE/DELETE/CREATE/DROP TABLE are **forwarded to master** (shows `⏳ Waiting response from master...`). Master can accept or reject. CREATE DB and DROP DB rejected (master-only). Supports `PROMOTE`.
- **Client** — Standalone remote CLI that connects to master over TCP. Same commands as master's CLI.

---

## Prerequisites

- Go 1.21+ installed (`go version`)

---

## Quick Start (4 Terminals)

### Terminal 1 — Master Node
```powershell
go run .\cmd\master\main.go
```
Default: `localhost:9000`. To change:
```powershell
$env:MASTER_PORT="9000"; go run .\cmd\master\main.go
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

### Terminal 4 — Remote Client (optional)
```powershell
go run .\cmd\client\main.go
```

### Terminal 5 — Web GUI (optional)
```powershell
go run .\cmd\gui\main.go
```
Then open http://localhost:8080

### Startup Sequence
```
Master starts (port 9000)
    ↓
Slave 1 starts (port 9001)
    ↓ sends REGISTER to master
Master adds slave1 to its list
    ↓ syncStateToSlave()
Master sends all existing DBs/Tables/Rows → slave1
    ↓ returns peer list (empty — first slave)
    ↓
Slave 2 starts (port 9002)
    ↓ sends REGISTER to master
Master adds slave2 to its list
    ↓ syncStateToSlave()
Master sends all existing data → slave2
    ↓ returns peer list ([slave1])
Slave2 stores slave1 as knownPeer for failover
```

---

## Multi-Machine Setup

Run the system across multiple machines (your laptop as master, teammates' laptops as slaves).

### Master Laptop
```powershell
# 1. Find your local IP first
ipconfig
# Look for IPv4 address, e.g. 192.168.1.5

# 2. Start master — MUST bind to 0.0.0.0 for external access
$env:MASTER_HOST="0.0.0.0"; go run .\cmd\master\main.go
```

### Teammate Slaves
On each teammate's laptop — one terminal per slave:
```powershell
# SLAVE_HOST = teammate's OWN IP (check with ipconfig), NOT the master's IP
# MASTER_HOST = your IP (where master is running)
$env:SLAVE_HOST="192.168.1.19"; $env:MASTER_HOST="192.168.1.5"; $env:SLAVE_ID="slave1"; $env:SLAVE_PORT="9001"; go run .\cmd\slave\main.go
```
```powershell
$env:SLAVE_HOST="192.168.1.20"; $env:MASTER_HOST="192.168.1.5"; $env:SLAVE_ID="slave2"; $env:SLAVE_PORT="9002"; go run .\cmd\slave\main.go
```
**Important:**
- `SLAVE_HOST` = **teammate's own** IP (for heartbeats/replication to reach them)
- `MASTER_HOST` = **your** laptop's IP (`192.168.1.5`)
- `SLAVE_ID` and `SLAVE_PORT` must be unique per teammate
- Slaves auto-discover each other via the master's peer list — no manual peer config needed

### Remote Client
You or a teammate can send commands to master from anywhere:
```powershell
$env:MASTER_HOST="192.168.1.5"; go run .\cmd\client\main.go
```

### Firewall
Ensure port `9000` is open inbound on the master laptop:
```powershell
# Windows Defender Firewall
New-NetFirewallRule -DisplayName "DistributedDB-Master" -Direction Inbound -Protocol TCP -LocalPort 9000 -Action Allow
```

### Master Comeback After Failure (Multi-Machine)
If your master laptop goes down and a teammate's slave was promoted to master, use `PROMOTED_HOST` to reclaim mastership:

```powershell
# On YOUR laptop when restarting the master after failure:
# Set PROMOTED_HOST to the promoted slave's IP:port
$env:PROMOTED_HOST="10.42.0.41:9001"; go run .\cmd\master\main.go
```

The master will:
1. Check localhost ports (nothing found — promoted slave is remote)
2. Check `PROMOTED_HOST` → finds the promoted slave
3. Ask you: `Send comeback request to promoted slave? (y/n):`
4. If you accept, the teammate's promoted slave is prompted to accept/reject
5. If both accept → promoted slave sends all data to master → steps down → all nodes return to original roles

---

## Architecture

```
+-----------------------+         +-----------------------+
|    Remote Client      |         |    Remote Client       |
|  go run cmd/client    |         |  go run cmd/client     |
+-----------------------+         +-----------------------+
         |                                   |
    TCP  |                              TCP  |
         v                                   v
+-----------------------------------------------+
|              Master Node (:9000)               |
|  - All writes processed here                  |
|  - Prompts for approval on slave requests     |
|  - Broadcasts to slaves                       |
|  - Heartbeat checker (5s)                     |
|  - Auto-persist to data/*.json                |
|  - Optional sharding                          |
+-----------------------------------------------+
      |                      |
  TCP |                  TCP |
      v                      v
+-------------+      +-------------+
| Slave 1     |      | Slave 2     |
| :9001       |      | :9002       |
|             |      |             |
| SELECT  → local    | SELECT  → local
| INSERT  → forward  | INSERT  → forward
| "Waiting for"      | "Waiting for"
| master..."         | master..."  |
| PROMOTE → takeover |             |
+-------------+      +-------------+
```

---

## CLI Commands

| Command | Example | Notes |
|---------|---------|-------|
| CREATE DB | `CREATE DB shop` | **Master only** (slaves reject) |
| CREATE TABLE | `CREATE TABLE shop.customers (id:INT,name:STRING,city:STRING)` | Slave forwards to master |
| INSERT | `INSERT shop.customers {"id":1,"name":"Alice","city":"Cairo"}` | Slave forwards to master. Duplicate `id` rejected |
| SELECT | `SELECT shop.customers` | **Locally** on any node |
| SELECT with filter | `SELECT shop.customers {"city":"Cairo"}` | **Locally** on any node (type-coercive matching) |
| UPDATE | `UPDATE shop.customers {"id":1} {"city":"Alexandria"}` | Slave forwards to master |
| DELETE | `DELETE shop.customers {"id":1}` | Slave forwards to master |
| DROP TABLE | `DROP TABLE shop.customers` | Slave forwards to master |
| DROP DB | `DROP DB shop` | **Master only** (slaves reject) |
| LIST DBS | `LIST DBS` | Locally on any node |
| LIST TABLES | `LIST TABLES shop` | Locally on any node |
| SHOW | `SHOW shop.customers` | Shows schema + row count |
| PROMOTE | `PROMOTE` | **Slave only** — take over as master |
| SHARD ENABLE | `SHARD ENABLE city` | **Master only** — route by shard key hash |
| SHARD DISABLE | `SHARD DISABLE` | **Master only** — revert to full replication |
| EXIT | `EXIT` | Quits node |

---

## Seed E-Commerce Data

A quick way to populate sample data for testing.

### Steps

1. **Start master** (Terminal 1):
```powershell
go run .\cmd\master\main.go
```

2. **Start slaves** (Terminal 2, 3, ...):
```powershell
$env:SLAVE_ID="slave1"; $env:SLAVE_PORT="9001"; go run .\cmd\slave\main.go
$env:SLAVE_ID="slave2"; $env:SLAVE_PORT="9002"; go run .\cmd\slave\main.go
```

3. **Run seed** (any terminal — master must be running):
```powershell
go run .\cmd\seed\main.go
```

4. **Verify on master** (Terminal 1):
```powershell
> SELECT ecommerce.customers
> SELECT ecommerce.products
> SELECT ecommerce.orders
> SELECT ecommerce.order_items
```

5. **Verify on any slave** (Terminal 2):
```powershell
> SELECT ecommerce.customers
```
Same rows appear — data auto-replicated from master.

### Schema

| Table | Rows | Columns |
|-------|------|---------|
| customers | 10 | id, name, email, city, age |
| products | 10 | id, name, category, price, stock |
| orders | 8 | id, customer_id, product_id, quantity, status, order_date |
| order_items | 15 | id, order_id, product_id, quantity, price |

---

## Operation Flows

### Normal Read/Write (client → master)
```
CLIENT                MASTER                SLAVE
  │                     │                     │
  │── INSERT ──────────→│                     │  Write arrives at master
  │                     │── INSERT (repl) ───→│  Broadcast to all slaves
  │                     │   save to disk      │  Apply locally
  │←──── OK ────────────│                     │
  │                     │                     │
  │── SELECT ──────────→│                     │  Read query
  │←─── result ─────────│                     │  Handled by master
  │                     │                     │
  │                     │── SELECT ──────────→│  Read query on slave
  │                     │←── result ──────────│  Handled locally
```

### Slave Forwarding + Master Approval
```
CLIENT                SLAVE                  MASTER
  │                     │                      │
  │── INSERT ──────────→│                      │  Write arrives at slave
  │                     │⏳ Waiting response.. │  Slave shows waiting msg
  │                     │── INSERT (forward) ─→│  Slave forwards to master
  │                     │                      │  Master shows APPROVAL REQUIRED
  │                     │                      │  Operator: Accept? (y/n): y
  │                     │                      │  → [ACCEPTED] → process + save
  │                     │                      │── INSERT (repl) ─→ all slaves
  │                     │←──── OK ──────────── │
  │←──── OK ────────────│                      │
```

If operator rejects (`n`):
```
  │                     │                      │
  │                     │                      │  Operator: Accept? (y/n): n
  │                     │                      │  → [REJECTED]
  │                     │← FAILED: rejected ───│
  │← FAILED: rejected ──│                      │
```

---

## Demo Walkthrough

### 1. Basic CRUD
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

### 2. Slave Forwarding + Master Approval
```powershell
# Terminal 2 (Slave 1)
> SELECT shop.customers
(same 2 rows appear — synced from master)
> INSERT shop.customers {"id":3,"name":"Charlie","city":"Cairo"}
⏳ Waiting response from master...
# Master Terminal shows:
# ═══════════════════════════════════════════
#   APPROVAL REQUIRED
#   Slave:     slave1
#   Request:   INSERT
#   Database:  shop
#   Table:     customers
#   Data:      {"city":"Cairo","id":3,"name":"Charlie"}
# ───────────────────────────────────────────
#   Accept? (y/n): y
#   → ACCEPTED
# ═══════════════════════════════════════════
OK: row inserted (affected: 1)
```

### 3. Rejected Request
```powershell
# Master operator rejects:
#   Accept? (y/n): n
#   → [REJECTED]
# Slave shows: FAILED: request rejected by master operator
```

### 4. Sharding Demo (E-Commerce DB)

```powershell
# Prerequisites: Master + 2 slaves running + seed data loaded (go run .\cmd\seed\main.go)
# Verify all 10 customers exist on every node:
> SELECT ecommerce.customers
[1] {"city":"Cairo","email":"alice@example.com","id":1,"joined_at":"2023-01-15",...}
[2] {"city":"Alexandria","email":"bob@example.com","id":2,"joined_at":"2023-02-20",...}
...
```

**Step 1 — Enable sharding on `city` (Master terminal):**
```
> SHARD ENABLE city
Sharding enabled on key 'city' across 2 slaves
```

**Step 2 — Insert new customers with different cities:**
```powershell
# On any node — these will be hashed by city value, landing on ONE slave each
> INSERT ecommerce.customers {"id":11,"name":"Cairo Test","city":"Cairo","email":"ctest@t.com","phone":"0111","joined_at":"2025-01-01"}
OK: row inserted (affected: 1)

> INSERT ecommerce.customers {"id":12,"name":"Alex Test","city":"Alexandria","email":"atest@t.com","phone":"0122","joined_at":"2025-01-01"}
OK: row inserted (affected: 1)

> INSERT ecommerce.customers {"id":13,"name":"Luxor Test","city":"Luxor","email":"ltest@t.com","phone":"0133","joined_at":"2025-01-01"}
OK: row inserted (affected: 1)
```

**Step 3 — Verify rows are split across slaves:**

On **Master** (has all rows — it processed the writes):
```
> SELECT ecommerce.customers
```
All 13 rows (10 original + 3 new) appear.

On **Slave 1** — only rows whose city hash maps to slave1:
```
> SELECT ecommerce.customers
```
You'll see only a subset — e.g., `"Luxor"` rows but NOT `"Cairo"` rows (depends on FNV-1a hash).

On **Slave 2** — only the complementary rows:
```
> SELECT ecommerce.customers
```
The rows missing from slave1 appear here.

**Step 4 — Try sharding by `category` on products:**
```powershell
> SHARD ENABLE category
Sharding enabled on key 'category' across 2 slaves

> INSERT ecommerce.products {"id":11,"name":"Tablet","category":"Electronics","price":8000,"stock":30}
# FNV-1a hash of "Electronics" → lands on one slave

> INSERT ecommerce.products {"id":12,"name":"Winter Jacket","category":"Clothing","price":1500,"stock":100}
# FNV-1a hash of "Clothing" → lands on the other slave
```

**Step 5 — Revert to full replication:**
```powershell
> SHARD DISABLE
Sharding disabled. Full replication resumed.
# All subsequent INSERTs broadcast to every slave again
# Existing sharded rows stay where they are (not redistributed)
```

### 5. Automatic Failover After Master Failure
```powershell
# Stop master (Ctrl+C in Terminal 1)

# Terminal 2 (Slave 1 - priority 1) shows:
[WARN] Master appears to be DOWN. Initiating automatic failover...
  Slave 'slave1' is now PROMOTED to master. All operations handled locally.

# Terminal 3 (Slave 2 - priority 2) shows:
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
⏳ Waiting response from master...
OK: row inserted (affected: 1)
> SELECT shop.customers
(5 rows on both slaves — consistent)
```

### 6. Web GUI Dashboard Demo
```
# Terminal: Start master + at least 1 slave first, then:
go run .\cmd\gui\main.go

# Open http://localhost:8080 in your browser

# Step 1: Connect
# Click "Connect" with default host:port (localhost:9000)
# Status badge changes from "Disconnected" → "Connected"

# Step 2: Query from the browser
# Type in the query box and click "Execute" (or Ctrl+Enter):
  CREATE DB shop
  INSERT shop.customers {"id":1,"name":"Alice","city":"Cairo"}
  SELECT shop.customers
  # Results appear in a table below

# Step 3: Browse databases
# Click a database name in the sidebar → tables expand
# Click a table name → auto-fills SELECT query and executes it

# Step 4: See changes live
  INSERT shop.customers {"id":2,"name":"Bob","city":"Alexandria"}
  SELECT shop.customers
  # Both rows appear in the table immediately

# Step 5: Multi-machine
# Change the connection to a teammate's master IP:
#   192.168.1.5 : 9000
# Click "Connect" again
```

### Scenario A: Normal Operation
- Master running, 2+ slaves connected
- Writes arrive at **any node** → always processed by master
- Reads arrive at **any node** → handled locally (instant)
- Master auto-saves after every write
- Heartbeats: master → slaves every 5s, slaves → master every 10s

### Scenario B: Slave Disconnects
```
Master sends heartbeat → no response
    ↓
Master marks slave as "Connected = false"
    ↓
Broadcasts skip that slave (other slaves still get data)
    ↓
When slave comes back → sends REGISTER again
    ↓
Master re-adds it + syncs full state (catch-up)
```

### Scenario C: Master Fails (Crash / Ctrl+C)
```
Slaves stop receiving heartbeats from master
    ↓
Each slave detects failure (10s timeout)
    ↓
Slave prints: "[WARN] Master appears to be DOWN."
    ↓
Each slave starts automatic failover using peer list from master registration:
  - Highest-priority slave (smallest number, e.g. slave1) promotes immediately
  - Other slaves wait (priority-1)*3s, checking for promoted peer
    ↓
If a promoted peer is found:
  → Slave registers with the promoted peer (new master)
  → Receives full state sync (clean slate — DB is dropped first)
  → Forwards writes to new master
  → Replication continues
    ↓
If no promoted peer is found (and peers are configured):
  → Slave keeps retrying indefinitely (prevents split-brain)
  → NEVER self-promotes unless no peers exist
```

Example with slave1 (priority 1) and slave2 (priority 2):
```
Master goes down
    ↓
slave1: promotes immediately → handles all writes locally
    ↓
slave2: discovers slave1 from knownPeers → waits 3s
    ↓
slave2: finds slave1 promoted → registers as slave
    ↓
slave2 forwards writes (including CREATE DB, DROP DB) to slave1
    ↓
slave1 (promoted) asks operator for approval before processing
    ↓
Operator accepts on slave1's terminal → slave1 processes + broadcasts
    ↓
All nodes consistent — replication continues under new master
```

### Scenario D: Master Restarts After Failure (Comeback)

**Same machine** (original master and slaves on the same computer):
```
Old master restarts → pings localhost:9001-9010 for promoted slaves
    ↓
If NO promoted slave found:
  → Loads data from disk, starts normally
  → Slaves that re-register get full state sync

If promoted slave FOUND (e.g. slave1 on port 9001):
  → Old master asks operator: "Send comeback request to promoted slave? (y/n):"
    ↓
  If operator says "n":
    → Old master exits (prevents split-brain)
    ↓
  If operator says "y":
    → Old master sends COMEBACK request to promoted slave
    ↓
  Promoted slave (slave1) shows approval prompt:
    "APPROVAL REQUIRED (Promoted Master)"
    "Slave: master-reclaim"
    "Accept? (y/n):"
    ↓
  If promoted slave operator REJECTS:
    → Promoted slave stays as master
    → Old master gets rejection → exits
    ↓
  If promoted slave operator ACCEPTS:
    → Promoted slave deep-copies its databases
    → Promoted slave clears its engine (drops all DBs)
    → Promoted slave steps down (promoted=false)
    → Resets masterClient to original master's address
    → Starts goroutine to re-register with old master (retries until master is ready)
    ↓
  Old master receives state → saves to disk → starts normally
    → (full rest of the cascade — see detailed flow below)
```

**Multi-machine** (original master on your laptop, promoted slave on teammate's laptop):
```
When you restart your laptop (original master):
  1. It scans localhost:9001-9010 → nothing found (promoted slave is remote)
  2. It checks $env:PROMOTED_HOST if set
  3. If PROMOTED_HOST is NOT set → master loads old data and starts normally
     → SPLIT-BRAIN: two masters running independently!

  TO FIX — set PROMOTED_HOST before starting the master:
    $env:PROMOTED_HOST="192.168.1.19:9001"; go run .\cmd\master\main.go

  With PROMOTED_HOST set:
    → Master connects to 192.168.1.19:9001
    → Finds promoted slave → asks operator: "Send comeback request? (y/n):"
    → If yes → same COMEBACK flow as same-machine case
    → All nodes return to original state
```

**Detailed comeback flow (after acceptance):**
```
Old master receives state → saves to disk → starts normally
  → Old master's TCP listener is now active on port 9000
    ↓
Promoted slave (now regular) re-registers with old master
  → Old master syncs state (clean slate since slave cleared its data)
    ↓
Ex-promoted slave sends MASTER_BACK message to all its peerReplicator
  peers (slave2, slave3) so they update masterClient to the original master
  → Those peers re-register with the old master directly
  → All nodes consistent — original slave1 is back as a normal slave
  → slave2 and slave3 write directly to old master (no chaining)

If original master comes back before PROMOTE:
  → Slaves detect master is online again
  → Slave prints: "[INFO] Master is back ONLINE."
  → Normal operation resumes
  → Slave re-registers → gets full state sync
```

### Scenario E: Sharding Enabled
```
Master: SHARD ENABLE city
    ↓
New INSERTs are hashed by city value → sent to ONE slave
  - "Cairo" → FNV hash → slave1
  - "Alexandria" → FNV hash → slave2
    ↓
SELECTs still work (each slave has its own shard data)
    ↓
Master: SHARD DISABLE
    ↓
Full replication resumes (broadcast to all slaves)
```

### Scenario F: Client Only
```
Client starts, connects to master via TCP
    ↓
Sends commands exactly like master's built-in CLI
    ↓
Master processes and returns results
    ↓
Client can be on a different machine (set MASTER_HOST)
```

### Scenario G: Seed Data
```
Start master first
    ↓
Run: go run .\cmd\seed\main.go
    ↓
Seed script creates "ecommerce" database + 4 tables
    ↓
Inserts 43 rows total (customers, products, orders, items)
    ↓
All data replicates to every connected slave
```

### Scenario H: Master Approval of Slave-Forwarded Writes
```
Slave forwards INSERT/UPDATE/DELETE/CREATE/DROP TABLE to master
    ↓
Master (or promoted slave) shows approval banner:
  Slave ID, request type, DB, table, data
    ↓
Operator types "y" (accept) or "n" (reject)
    ↓
If accepted:
    → Master processes the request normally
    → Broadcasts replication to all slaves
    → Slave gets OK response
If rejected:
    → Master does NOT process the request
    → Slave gets "FAILED: request rejected by master operator"
    ↓
Direct client requests skip approval — processed immediately
Requests from master's own CLI also skip approval
    ↓
Promoted slave also asks for approval when receiving forwarded writes
```

### Scenario I: Persistence / Restart
```
Master creates DBs → auto-saves to data/*.json
    ↓
Stop master (Ctrl+C)
    ↓
Start master again → loads all .json files
    ↓
Previous data is available immediately
    ↓
Slaves that connect get full catch-up sync
```

### Scenario J: Duplicate ID Rejection
```
Insert row with id=1 → OK
    ↓
Insert another row with id=1 → FAILED: duplicate key
    ↓
Only rows with unique id values are accepted
    ↓
Applies on master, slave (forwarded), and promoted master
```

### Scenario K: Cascading Failover
```
Master goes down → slave1 promotes
    ↓
slave2 registers with promoted slave1 → replication continues
    ↓
Promoted slave1 also goes down (Ctrl+C)
    ↓
slave2 was registered with slave1, not promoted
    ↓
slave2 detects promoted master (slave1) is down
    ↓
slave2 has no higher-priority peers → waits indefinitely
    ↓
No split-brain — slave2 never self-promotes if peers exist
    ↓
Manual intervention needed: type PROMOTE on slave2
```

### Scenario L: Slaves Start Before Master
```
Slave 1 starts → master not available
    ↓
slave1 retries registration every 5 seconds:
  "Failed to register with master at localhost:9000: ... Retrying in 5s..."
    ↓
Slave 2 starts → same retry loop
    ↓
Both slaves continue waiting (SELECT works locally)
    ↓
Master starts → both slaves detect it → register automatically
    ↓
Both slaves receive full state sync → normal operation resumes
```

### Scenario M: Manual PROMOTE
```
Slave CLI:
> PROMOTE
This slave is now PROMOTED to master. All operations handled locally.
    ↓
Slave stops forwarding writes → handles everything locally
    ↓
CREATE DB and DROP DB become available on this node
    ↓
Other slaves can register with this promoted slave
    ↓
Use when automatic failover doesn't apply (e.g., network partition)
```

---

## Command Summary by Node

| Node | Accepts | Rejects |
|------|---------|---------|
| **Master** | Everything (CREATE, INSERT, SELECT, UPDATE, DELETE, DROP, SHARD, PROMOTE) | Nothing |
| **Slave** | Everything forwarded to current master (original or promoted) | Nothing (master decides) |
| **Promoted Slave** | Everything (local, no forwarding) | Nothing |
| **Client** | Everything (sent to master) | Depends on master's response |

---

## Persistence

Master saves all databases as JSON files in the `data/` directory:
```
data/
├── shop.json
└── ecommerce.json
```
On restart, master loads them automatically. Set custom path:
```powershell
$env:DATA_DIR="mydata"; go run .\cmd\master\main.go
```

---

## Run Tests

```powershell
go test ./...          # all tests (unit + integration + fault tolerance)
go test ./... -v       # verbose
go test ./tests/ -v    # integration tests only
go test ./tests/ -v -run TestFaultTolerance  # fault tolerance only
```

---

## Web GUI Dashboard

A web-based dashboard for executing queries and browsing data through your browser.

```powershell
# Run the GUI dashboard
go run .\cmd\gui\main.go
```

Open http://localhost:8080 in your browser.

**Features:**
- Query editor with syntax examples (`SELECT`, `INSERT`, `CREATE`, etc.)
- Results displayed in a table
- Database browser sidebar (list databases, expand to see tables, click to query)
- Connection manager (connect/disconnect to master)
- Live status indicator (connected/disconnected/master down)

```powershell
# Custom port
$env:GUI_PORT="9090"; go run .\cmd\gui\main.go
```

---

## Build Binaries

```powershell
go build -o bin\master.exe .\cmd\master\main.go
go build -o bin\slave.exe .\cmd\slave\main.go
go build -o bin\client.exe .\cmd\client\main.go
go build -o bin\seed.exe .\cmd\seed\main.go
go build -o bin\gui.exe .\cmd\gui\main.go
```
Then run directly: `.\bin\master.exe`

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MASTER_HOST` | localhost | Master hostname (use `0.0.0.0` for multi-machine) |
| `MASTER_PORT` | 9000 | Master port |
| `SLAVE_ID` | slave1 | Slave node identifier (numeric suffix = failover priority) |
| `SLAVE_HOST` | localhost | Slave own IP (must set to teammate's LAN IP in multi-machine) |
| `SLAVE_PORT` | 9001 | Slave port |
| `SLAVE_PEERS` | (optional) | Fallback peer list: `id1:host1:port1,id2:host2:port2` |
| `DATA_DIR` | data | Persistence directory (master only) |
| `GUI_PORT` | 8080 | Web dashboard HTTP port |
| `PROMOTED_HOST` | (optional) | Address of promoted slave for master comeback (e.g. `192.168.1.19:9001`) |
