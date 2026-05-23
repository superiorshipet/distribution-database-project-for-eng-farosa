package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"distributed-db-project/internal/protocol"
	"distributed-db-project/internal/query"
	"distributed-db-project/internal/replication"
	"distributed-db-project/internal/storage"
	"distributed-db-project/pkg/models"
)

var (
	engine         = storage.New()
	masterClient   *protocol.Client
	peerReplicator = replication.New()
	masterDown     bool
	promoted       bool
	knownPeers     []models.NodeInfo // populated from master's registration response
)

type approvalRequest struct {
	msg      models.QueryMessage
	slaveID  string
	response chan bool
}

var (
	approvalChan = make(chan approvalRequest, 10)
	stdinLines   = make(chan string)
)

func main() {
	nodeID := getEnv("SLAVE_ID", "slave1")
	host := getEnv("SLAVE_HOST", "localhost")
	port := getEnvInt("SLAVE_PORT", 9001)
	masterHost := getEnv("MASTER_HOST", "localhost")
	masterPort := getEnvInt("MASTER_PORT", 9000)

	masterClient = protocol.NewClient(masterHost, masterPort)
	handler := query.NewHandler(engine)

	server := protocol.NewServer(host, port, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
		if msg.IsReplication {
			return handler.Handle(msg)
		}
		switch msg.Type {
		case models.QueryHeartbeat:
			return models.QueryResponse{Success: true, Message: "alive", Promoted: promoted}, nil
		case models.QueryRegister:
			if promoted {
				slaveHost := msg.SenderID
				if h, ok := msg.Updates["host"]; ok {
					slaveHost = fmt.Sprintf("%v", h)
				}
				slavePort := 0
				if p, ok := msg.Updates["port"]; ok {
					fmt.Sscanf(fmt.Sprintf("%v", p), "%d", &slavePort)
				}
				peerReplicator.AddSlave(msg.SenderID, slaveHost, slavePort)
				go syncStateToPeer(msg.SenderID, slaveHost, slavePort)
				return models.QueryResponse{Success: true, Message: "registered with promoted slave"}, nil
			}
			return models.QueryResponse{Success: false, Error: "slave not promoted"}, nil
		case models.QuerySelect, models.QueryListDBs, models.QueryListTables:
			return handler.Handle(msg)
		case models.QueryCreateDB, models.QueryCreateTable, models.QueryInsert, models.QueryUpdate, models.QueryDelete, models.QueryDropTable, models.QueryDropDB:
			if promoted {
				if msg.ForwardedBy != "" {
					respChan := make(chan bool)
					approvalChan <- approvalRequest{
						msg:      msg,
						slaveID:  msg.ForwardedBy,
						response: respChan,
					}
					if !<-respChan {
						return models.QueryResponse{Success: false, Error: fmt.Sprintf("request rejected by promoted master operator")}, nil
					}
					fmt.Printf("[ACCEPTED] Request from slave '%s': %s\n", msg.ForwardedBy, msg.Type)
				}
				resp, err := handler.Handle(msg)
				if err == nil && resp.Success {
					peerReplicator.Broadcast(msg)
				}
				return resp, err
			}
			if msg.Type == models.QueryDropDB {
				return models.QueryResponse{Success: false, Error: "only master can drop databases"}, nil
			}
			return forwardToMaster(msg)
		case models.QueryComeback:
			if promoted {
				respChan := make(chan bool)
				approvalChan <- approvalRequest{
					msg:      msg,
					slaveID:  msg.SenderID,
					response: respChan,
				}
				if !<-respChan {
					return models.QueryResponse{Success: false, Error: "comeback rejected by promoted master operator"}, nil
				}
				fmt.Printf("[ACCEPTED] Original master comeback request from '%s'\n", msg.SenderID)
				allDBs := engine.GetAllDatabases()
				databases := make([]*models.Database, 0, len(allDBs))
				for _, db := range allDBs {
					data, _ := json.Marshal(db)
					var copy models.Database
					json.Unmarshal(data, &copy)
					databases = append(databases, &copy)
				}
				for _, name := range engine.ListDatabases() {
					engine.DropDatabase(name)
				}
				promoted = false
				masterDown = false
				masterHost := getEnv("MASTER_HOST", "localhost")
				masterPort := getEnvInt("MASTER_PORT", 9000)
				masterClient = protocol.NewClient(masterHost, masterPort)
				go func() {
					registerWithMaster(getEnv("SLAVE_ID", "slave1"), masterHost, masterPort)
					for _, peer := range peerReplicator.GetSlaves() {
						client := protocol.NewClient(peer.Host, peer.Port)
						client.SendAndReceiveOnce(models.QueryMessage{
							Type:        models.QueryMasterBack,
							ForwardedBy: fmt.Sprintf("%s:%d", masterHost, masterPort),
						})
					}
				}()
				return models.QueryResponse{
					Success:   true,
					Message:   "comeback approved, promoted slave stepping down",
					Databases: databases,
				}, nil
			}
			return models.QueryResponse{Success: false, Error: "slave not promoted"}, nil
		case models.QueryMasterBack:
			if promoted {
				return models.QueryResponse{Success: false, Error: "slave is promoted"}, nil
			}
			parts := strings.SplitN(msg.ForwardedBy, ":", 2)
			if len(parts) == 2 {
				host := parts[0]
				port, err := strconv.Atoi(parts[1])
				if err == nil {
					masterClient = protocol.NewClient(host, port)
					masterDown = false
					go registerWithMaster(getEnv("SLAVE_ID", "slave1"), host, port)
					return models.QueryResponse{Success: true, Message: fmt.Sprintf("master updated to %s:%d", host, port)}, nil
				}
			}
			return models.QueryResponse{Success: false, Error: "invalid master address"}, nil
		default:
			return models.QueryResponse{}, fmt.Errorf("unknown query type: %s", msg.Type)
		}
	})

	if err := server.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start slave: %v\n", err)
		os.Exit(1)
	}

	go registerWithMaster(nodeID, masterHost, masterPort)
	go watchMasterHealth()
	go stdinReader()
	go startCLI(nodeID)

	select {}
}

func forwardToMaster(msg models.QueryMessage) (models.QueryResponse, error) {
	if promoted {
		return promotedHandler(msg)
	}
	if masterDown {
		return models.QueryResponse{Success: false, Error: "master is down"}, nil
	}
	fmt.Println("⏳ Waiting response from master...")
	msg.ForwardedBy = getEnv("SLAVE_ID", "slave1")
	resp, err := masterClient.SendAndReceiveOnce(msg)
	if err != nil {
		if !masterDown {
			masterDown = true
			fmt.Println("\n[WARN] Master appears to be DOWN. Initiating automatic failover...")
			go autoPromoteAfterDelay()
		}
		return models.QueryResponse{Success: false, Error: "master is down"}, nil
	}
	return resp, nil
}

func promotedHandler(msg models.QueryMessage) (models.QueryResponse, error) {
	h := query.NewHandler(engine)
	resp, err := h.Handle(msg)
	if err == nil && resp.Success {
		if len(peerReplicator.GetSlaves()) == 0 {
			fmt.Println("[INFO] No registered peers to replicate to")
		}
		peerReplicator.Broadcast(msg)
	}
	return resp, err
}

func watchMasterHealth() {
	for {
		time.Sleep(10 * time.Second)
		if promoted {
			continue
		}
		msg := models.QueryMessage{Type: models.QueryHeartbeat, SenderID: "slave-health"}
		_, err := masterClient.SendAndReceiveOnce(msg)
		if err != nil {
			if !masterDown {
				masterDown = true
				fmt.Println("\n[WARN] Master appears to be DOWN. Initiating automatic failover...")
				go autoPromoteAfterDelay()
			}
		} else if masterDown {
			masterDown = false
			fmt.Println("\n[INFO] Master is back ONLINE.")
		}
	}
}

func extractPriority(nodeID string) int {
	numStr := strings.TrimLeft(nodeID, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_")
	if numStr == "" {
		return 999
	}
	n, err := strconv.Atoi(numStr)
	if err != nil {
		return 999
	}
	return n
}

func autoPromoteAfterDelay() {
	nodeID := getEnv("SLAVE_ID", "slave1")
	priority := extractPriority(nodeID)

	var peers []models.NodeInfo
	if len(knownPeers) > 0 {
		peers = knownPeers
	} else {
		peers = parsePeers(getEnv("SLAVE_PEERS", ""))
	}

	if priority > 1 {
		delay := time.Duration(priority-1) * 3 * time.Second
		fmt.Printf("  Waiting up to %v for higher-priority slave to take over...\n", delay)
		checkInterval := 500 * time.Millisecond
		for waited := time.Duration(0); waited < delay; waited += checkInterval {
			time.Sleep(checkInterval)
			if !masterDown || promoted {
				return
			}
			for _, peer := range peers {
				peerPriority := extractPriority(peer.ID)
				if peerPriority >= priority {
					continue
				}
				client := protocol.NewClient(peer.Host, peer.Port)
				regMsg := models.QueryMessage{
					Type:     models.QueryRegister,
					SenderID: nodeID,
					Updates: map[string]interface{}{
						"host": getEnv("SLAVE_HOST", "localhost"),
						"port": getEnvInt("SLAVE_PORT", 9001),
					},
				}
				resp, err := client.SendAndReceiveOnce(regMsg)
				if err == nil && resp.Success {
					fmt.Printf("  Registered with promoted peer '%s' (%s:%d) as new master\n", peer.ID, peer.Host, peer.Port)
					masterClient = protocol.NewClient(peer.Host, peer.Port)
					masterDown = false
					fmt.Println("  Replication will continue under the new master.")
					return
				}
			}
		}
		if len(peers) > 0 && masterDown && !promoted {
			fmt.Println("  Keep retrying registration with higher-priority peers...")
			for {
				time.Sleep(checkInterval)
				if !masterDown || promoted {
					return
				}
				for _, peer := range peers {
					peerPriority := extractPriority(peer.ID)
					if peerPriority >= priority {
						continue
					}
					client := protocol.NewClient(peer.Host, peer.Port)
					regMsg := models.QueryMessage{
						Type:     models.QueryRegister,
						SenderID: nodeID,
						Updates: map[string]interface{}{
							"host": getEnv("SLAVE_HOST", "localhost"),
							"port": getEnvInt("SLAVE_PORT", 9001),
						},
					}
					resp, err := client.SendAndReceiveOnce(regMsg)
					if err == nil && resp.Success {
						fmt.Printf("  Registered with promoted peer '%s' (%s:%d) as new master\n", peer.ID, peer.Host, peer.Port)
						masterClient = protocol.NewClient(peer.Host, peer.Port)
						masterDown = false
						fmt.Println("  Replication will continue under the new master.")
						return
					}
				}
			}
		}
		for {
			time.Sleep(5 * time.Second)
			if !masterDown || promoted {
				return
			}
		}
	}

	if masterDown && !promoted {
		promoted = true
		fmt.Printf("  Slave '%s' is now PROMOTED to master. All operations handled locally.\n", nodeID)
	}
}

func parsePeers(peersStr string) []models.NodeInfo {
	if peersStr == "" {
		return nil
	}
	var peers []models.NodeInfo
	for _, part := range strings.Split(peersStr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		fields := strings.Split(part, ":")
		if len(fields) != 3 {
			continue
		}
		port, err := strconv.Atoi(strings.TrimSpace(fields[2]))
		if err != nil {
			continue
		}
		peers = append(peers, models.NodeInfo{
			ID:   strings.TrimSpace(fields[0]),
			Host: strings.TrimSpace(fields[1]),
			Port: port,
		})
	}
	return peers
}

func stdinReader() {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		stdinLines <- scanner.Text()
	}
}

func syncStateToPeer(slaveID, host string, port int) {
	client := protocol.NewClient(host, port)
	for _, dbName := range engine.ListDatabases() {
		db, err := engine.GetDatabase(dbName)
		if err != nil {
			continue
		}
		client.SendAndReceiveOnce(models.QueryMessage{
			Type:          models.QueryDropDB,
			DBName:        dbName,
			IsReplication: true,
		})
		client.SendAndReceiveOnce(models.QueryMessage{
			Type:          models.QueryCreateDB,
			DBName:        dbName,
			IsReplication: true,
		})
		for _, tbl := range db.Tables {
			client.SendAndReceiveOnce(models.QueryMessage{
				Type:          models.QueryCreateTable,
				DBName:        dbName,
				TableName:     tbl.Name,
				Columns:       tbl.Columns,
				IsReplication: true,
			})
			for _, row := range tbl.Rows {
				client.SendAndReceiveOnce(models.QueryMessage{
					Type:          models.QueryInsert,
					DBName:        dbName,
					TableName:     tbl.Name,
					Row:           row,
					IsReplication: true,
				})
			}
		}
	}
	fmt.Printf("  State synced to peer '%s' (%s:%d)\n", slaveID, host, port)
}

func registerWithMaster(nodeID, masterHost string, masterPort int) {
	slaveHost := getEnv("SLAVE_HOST", "localhost")
	slavePort := getEnvInt("SLAVE_PORT", 9001)
	msg := models.QueryMessage{
		Type:     models.QueryRegister,
		SenderID: nodeID,
		Updates: map[string]interface{}{
			"host": slaveHost,
			"port": slavePort,
		},
	}
	for {
		resp, err := masterClient.SendAndReceiveOnce(msg)
		if err != nil {
			fmt.Printf("Failed to register with master at %s:%d: %v. Retrying in 5s...\n", masterHost, masterPort, err)
			time.Sleep(5 * time.Second)
			continue
		}
		fmt.Printf("Registered with master: %s\n", resp.Message)
		if len(resp.Peers) > 0 {
			knownPeers = resp.Peers
			fmt.Printf("  Known peers from master:\n")
			for _, p := range resp.Peers {
				fmt.Printf("    - %s (%s:%d)\n", p.ID, p.Host, p.Port)
			}
		}
		return
	}
}

func startCLI(nodeID string) {
	fmt.Printf("\n=== Distributed DB - Slave Node '%s' CLI ===\n", nodeID)
	fmt.Println("Commands: same as master. SELECT/SHOW/LIST handled locally; writes forwarded to master.")
	fmt.Println("  PROMOTE          - force promote this slave to master (manual override)")
	fmt.Println("  Auto-failover: when master is down, highest-priority slave promotes automatically.")
	for {
		var line string
		select {
		case req := <-approvalChan:
			fmt.Printf("\n═══════════════════════════════════════════\n")
			fmt.Printf("  APPROVAL REQUIRED (Promoted Master)\n")
			fmt.Printf("  Slave:     %s\n", req.slaveID)
			fmt.Printf("  Request:   %s\n", req.msg.Type)
			fmt.Printf("  Database:  %s\n", req.msg.DBName)
			fmt.Printf("  Table:     %s\n", req.msg.TableName)
			if req.msg.Row != nil {
				b, _ := json.Marshal(req.msg.Row)
				fmt.Printf("  Data:      %s\n", string(b))
			}
			if len(req.msg.Updates) > 0 {
				b, _ := json.Marshal(req.msg.Updates)
				fmt.Printf("  Updates:   %s\n", string(b))
			}
			if len(req.msg.Filters) > 0 {
				b, _ := json.Marshal(req.msg.Filters)
				fmt.Printf("  Filters:   %s\n", string(b))
			}
			fmt.Println("───────────────────────────────────────────")
			fmt.Print("  Accept? (y/n): ")
			answer := <-stdinLines
			answer = strings.TrimSpace(strings.ToLower(answer))
			accepted := answer == "y" || answer == "yes"
			if accepted {
				fmt.Println("  → ACCEPTED")
			} else {
				fmt.Println("  → REJECTED")
			}
			fmt.Println("═══════════════════════════════════════════")
			req.response <- accepted
			continue
		case l := <-stdinLines:
			line = l
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Fields(line)
		cmd := strings.ToUpper(parts[0])

		switch cmd {
		case "EXIT", "QUIT":
			fmt.Println("Bye!")
			os.Exit(0)
		case "PROMOTE":
			promoted = true
			masterDown = true
			fmt.Println("This slave is now PROMOTED to master. All operations handled locally.")
		case "CREATE":
			if len(parts) < 3 {
				fmt.Println("Usage: CREATE DB <name> or CREATE TABLE <db>.<table> (col:type,...)")
				continue
			}
			sub := strings.ToUpper(parts[1])
			switch sub {
		case "DB":
				msg := models.QueryMessage{Type: models.QueryCreateDB, DBName: parts[2]}
				printResp(forwardToMaster(msg))
			case "TABLE":
				if len(parts) < 4 {
					fmt.Println("Usage: CREATE TABLE <db>.<table> (col1:type,col2:type,...)")
					continue
				}
				dbTable := strings.Split(parts[2], ".")
				if len(dbTable) != 2 {
					fmt.Println("Format: <db>.<table>")
					continue
				}
				colsDef := strings.Trim(parts[3], "()")
				columns := make([]models.Column, 0)
				for _, spec := range strings.Split(colsDef, ",") {
					cs := strings.SplitN(strings.TrimSpace(spec), ":", 2)
					if len(cs) != 2 {
						fmt.Printf("Bad column spec: %s\n", spec)
						continue
					}
					columns = append(columns, models.Column{
						Name: strings.TrimSpace(cs[0]),
						Type: models.ColumnType(strings.ToUpper(strings.TrimSpace(cs[1]))),
					})
				}
				msg := models.QueryMessage{
					Type:      models.QueryCreateTable,
					DBName:    dbTable[0],
					TableName: dbTable[1],
					Columns:   columns,
				}
				printResp(forwardToMaster(msg))
			default:
				fmt.Printf("Unknown: %s\n", sub)
			}
		case "DROP":
			if len(parts) < 3 {
				fmt.Println("Usage: DROP DB <name> or DROP TABLE <db>.<table>")
				continue
			}
			sub := strings.ToUpper(parts[1])
			switch sub {
			case "DB":
				msg := models.QueryMessage{Type: models.QueryDropDB, DBName: parts[2]}
				printResp(forwardToMaster(msg))
			case "TABLE":
				dbTable := strings.Split(parts[2], ".")
				if len(dbTable) != 2 {
					fmt.Println("Format: <db>.<table>")
					continue
				}
				msg := models.QueryMessage{Type: models.QueryDropTable, DBName: dbTable[0], TableName: dbTable[1]}
				printResp(forwardToMaster(msg))
			default:
				fmt.Printf("Unknown: %s\n", sub)
			}
		case "INSERT":
			if len(parts) < 3 {
				fmt.Println("Usage: INSERT <db>.<table> <json_row>")
				continue
			}
			dbTable := strings.Split(parts[1], ".")
			if len(dbTable) != 2 {
				fmt.Println("Format: <db>.<table>")
				continue
			}
			var row models.Row
			if err := json.Unmarshal([]byte(strings.Join(parts[2:], " ")), &row); err != nil {
				fmt.Printf("Bad JSON: %v\n", err)
				continue
			}
			msg := models.QueryMessage{
				Type:      models.QueryInsert,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Row:       row,
			}
			printResp(forwardToMaster(msg))
		case "SELECT":
			if len(parts) < 2 {
				fmt.Println("Usage: SELECT <db>.<table> [json_filters]")
				continue
			}
			dbTable := strings.Split(parts[1], ".")
			if len(dbTable) != 2 {
				fmt.Println("Format: <db>.<table>")
				continue
			}
			filters := make(models.Row)
			if len(parts) > 2 {
				json.Unmarshal([]byte(strings.Join(parts[2:], " ")), &filters)
			}
			msg := models.QueryMessage{
				Type:      models.QuerySelect,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
			}
			resp, err := handlerFromCLI(msg)
			printRespErr(resp, err)
			if resp.Success {
				printRows(resp.Rows)
			}
		case "UPDATE":
			if len(parts) < 4 {
				fmt.Println("Usage: UPDATE <db>.<table> <filters_json> <updates_json>")
				continue
			}
			dbTable := strings.Split(parts[1], ".")
			if len(dbTable) != 2 {
				continue
			}
			filters := make(models.Row)
			updates := make(map[string]interface{})
			json.Unmarshal([]byte(parts[2]), &filters)
			json.Unmarshal([]byte(parts[3]), &updates)
			msg := models.QueryMessage{
				Type:      models.QueryUpdate,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
				Updates:   updates,
			}
			printResp(forwardToMaster(msg))
		case "DELETE":
			if len(parts) < 2 {
				fmt.Println("Usage: DELETE <db>.<table> [json_filters]")
				continue
			}
			dbTable := strings.Split(parts[1], ".")
			if len(dbTable) != 2 {
				continue
			}
			filters := make(models.Row)
			if len(parts) > 2 {
				json.Unmarshal([]byte(strings.Join(parts[2:], " ")), &filters)
			}
			msg := models.QueryMessage{
				Type:      models.QueryDelete,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
			}
			printResp(forwardToMaster(msg))
		case "LIST":
			if len(parts) < 2 {
				fmt.Println("Usage: LIST DBS | LIST TABLES <db>")
				continue
			}
			sub := strings.ToUpper(parts[1])
			switch sub {
			case "DBS":
				dbs := engine.ListDatabases()
				fmt.Println("Databases:")
				for _, name := range dbs {
					fmt.Printf("  - %s\n", name)
				}
			case "TABLES":
				if len(parts) < 3 {
					fmt.Println("Usage: LIST TABLES <db>")
					continue
				}
				tables, err := engine.ListTables(parts[2])
				if err != nil {
					fmt.Printf("Error: %v\n", err)
					continue
				}
				fmt.Printf("Tables in '%s':\n", parts[2])
				for _, name := range tables {
					fmt.Printf("  - %s\n", name)
				}
			}
		case "SHOW":
			if len(parts) < 2 {
				fmt.Println("Usage: SHOW <db>.<table>")
				continue
			}
			dbTable := strings.Split(parts[1], ".")
			if len(dbTable) != 2 {
				fmt.Println("Format: <db>.<table>")
				continue
			}
			tbl, err := engine.GetTable(dbTable[0], dbTable[1])
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				continue
			}
			fmt.Printf("Table: %s.%s (%d rows)\n", dbTable[0], dbTable[1], len(tbl.Rows))
			fmt.Println("Columns:")
			for _, col := range tbl.Columns {
				fmt.Printf("  - %s (%s)\n", col.Name, col.Type)
			}
		default:
			fmt.Printf("Unknown: %s\n", cmd)
		}
	}
}

func handlerFromCLI(msg models.QueryMessage) (models.QueryResponse, error) {
	h := query.NewHandler(engine)
	return h.Handle(msg)
}

func printResp(resp models.QueryResponse, err error) {
	printRespErr(resp, err)
}

func printRespErr(resp models.QueryResponse, err error) {
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	if resp.Success {
		fmt.Printf("OK: %s (affected: %d)\n", resp.Message, resp.Affected)
	} else {
		fmt.Printf("FAILED: %s\n", resp.Error)
	}
}

func printRows(rows []models.Row) {
	if len(rows) == 0 {
		fmt.Println("(no rows)")
		return
	}
	for i, row := range rows {
		b, _ := json.MarshalIndent(row, "  ", "  ")
		fmt.Printf("[%d] %s\n", i+1, string(b))
	}
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if val := os.Getenv(key); val != "" {
		var n int
		if _, err := fmt.Sscanf(val, "%d", &n); err == nil {
			return n
		}
	}
	return defaultVal
}
