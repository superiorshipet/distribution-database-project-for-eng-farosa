package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"distributed-db-project/internal/protocol"
	"distributed-db-project/internal/query"
	"distributed-db-project/internal/replication"
	"distributed-db-project/internal/shard"
	"distributed-db-project/internal/storage"
	"distributed-db-project/pkg/models"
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

var (
	engine     = storage.New()
	replicator = replication.New()
	sharder    = shard.New()
	dataDir    string
)

func main() {
	host := getEnv("MASTER_HOST", "localhost")
	port := getEnvInt("MASTER_PORT", 9000)
	dataDir = getEnv("DATA_DIR", "data")

	if checkAlreadyPromoted() {
		fmt.Println("ERROR: a slave is already promoted as master. Stop the promoted slave first.")
		os.Exit(1)
	}

	engine.Load(dataDir)

	handler := query.NewHandler(engine)

	server := protocol.NewServer(host, port, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
		switch msg.Type {
		case models.QueryRegister:
			slaveHost := msg.SenderID
			if h, ok := msg.Updates["host"]; ok {
				slaveHost = fmt.Sprintf("%v", h)
			}
			slavePort := 0
			if p, ok := msg.Updates["port"]; ok {
				fmt.Sscanf(fmt.Sprintf("%v", p), "%d", &slavePort)
			}
			replicator.AddSlave(msg.SenderID, slaveHost, slavePort)
			go syncStateToSlave(slaveHost, slavePort)
			// Build peer list so every slave knows about all other slaves
			var peers []models.NodeInfo
			for _, s := range replicator.GetSlaves() {
				if s.ID != msg.SenderID {
					peers = append(peers, models.NodeInfo{
						ID:   s.ID,
						Host: s.Host,
						Port: s.Port,
					})
				}
			}
			return models.QueryResponse{Success: true, Message: "registered", Peers: peers}, nil
		case models.QueryCreateDB, models.QueryCreateTable, models.QueryInsert, models.QueryUpdate, models.QueryDelete, models.QueryDropTable, models.QueryDropDB:
			if msg.ForwardedBy != "" {
				respChan := make(chan bool)
				approvalChan <- approvalRequest{
					msg:      msg,
					slaveID:  msg.ForwardedBy,
					response: respChan,
				}
				if !<-respChan {
					return models.QueryResponse{Success: false, Error: fmt.Sprintf("request rejected by master operator")}, nil
				}
				fmt.Printf("[ACCEPTED] Request from slave '%s': %s\n", msg.ForwardedBy, msg.Type)
			}
			resp, err := handler.Handle(msg)
			if err == nil && resp.Success {
				if sharder.IsEnabled() && msg.Type == models.QueryInsert && msg.Row != nil {
					if val, ok := msg.Row[sharder.ShardKey()]; ok {
						if nodeID, nodeErr := sharder.GetNode(val); nodeErr == nil && nodeID != "" {
							replicator.SendTo(nodeID, msg)
						} else {
							replicator.Broadcast(msg)
						}
					} else {
						replicator.Broadcast(msg)
					}
				} else {
					replicator.Broadcast(msg)
				}
			}
			if err == nil && resp.Success {
				if saveErr := engine.Save(dataDir); saveErr != nil {
					fmt.Fprintf(os.Stderr, "Auto-save error: %v\n", saveErr)
				}
			}
			return resp, err
		default:
			return handler.Handle(msg)
		}
	})

	if err := server.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to start master: %v\n", err)
		os.Exit(1)
	}

	replicator.StartHeartbeatChecker(5*time.Second, func(id string) {
		fmt.Printf("Slave %s lost connection\n", id)
	})

	go stdinReader()
	go startCLI()

	select {}
}

func stdinReader() {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		stdinLines <- scanner.Text()
	}
}

func startCLI() {
	fmt.Println("\n=== Distributed DB - Master Node CLI ===")
	fmt.Println("Commands: CREATE DB <name>, DROP DB <name>, CREATE TABLE <db>.<table> (col1:type,col2:type...), INSERT, SELECT, UPDATE, DELETE, LIST DBS, LIST TABLES <db>, SHOW <db>.<table>, SHARD ENABLE <key>, SHARD DISABLE, EXIT")
	fmt.Println("Use JSON format for INSERT/SELECT/UPDATE/DELETE operations.")
	fmt.Print("\n> ")
	for {
		var line string
		select {
		case req := <-approvalChan:
			fmt.Printf("\n═══════════════════════════════════════════\n")
			fmt.Printf("  APPROVAL REQUIRED\n")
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
			fmt.Print("\n> ")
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
		case "CREATE":
			if len(parts) < 3 {
				fmt.Println("Usage: CREATE DB <name>")
				continue
			}
			sub := strings.ToUpper(parts[1])
			switch sub {
			case "DB":
				msg := models.QueryMessage{Type: models.QueryCreateDB, DBName: parts[2]}
				resp, err := handlerFromCLI(msg)
				printResp(resp, err)
			case "TABLE":
				if len(parts) < 4 {
					fmt.Println("Usage: CREATE TABLE <db>.<table> (col1:type,col2:type...)")
					continue
				}
				dbTable := strings.Split(parts[2], ".")
				if len(dbTable) != 2 {
					fmt.Println("Format: <db>.<table>")
					continue
				}
				colsDef := strings.Trim(parts[3], "()")
				colSpecs := strings.Split(colsDef, ",")
				columns := make([]models.Column, 0)
				for _, spec := range colSpecs {
					parts := strings.SplitN(strings.TrimSpace(spec), ":", 2)
					if len(parts) != 2 {
						fmt.Printf("Bad column spec: %s\n", spec)
						continue
					}
					columns = append(columns, models.Column{
						Name: strings.TrimSpace(parts[0]),
						Type: models.ColumnType(strings.ToUpper(strings.TrimSpace(parts[1]))),
					})
				}
				msg := models.QueryMessage{
					Type:      models.QueryCreateTable,
					DBName:    dbTable[0],
					TableName: dbTable[1],
					Columns:   columns,
				}
				resp, err := handlerFromCLI(msg)
				printResp(resp, err)
			default:
				fmt.Printf("Unknown subcommand: %s\n", sub)
			}
		case "DROP":
			if len(parts) < 3 {
				fmt.Println("Usage: DROP DB <name>")
				continue
			}
			sub := strings.ToUpper(parts[1])
			switch sub {
			case "DB":
				msg := models.QueryMessage{Type: models.QueryDropDB, DBName: parts[2]}
				resp, err := handlerFromCLI(msg)
				printResp(resp, err)
			case "TABLE":
				dbTable := strings.Split(parts[2], ".")
				if len(dbTable) != 2 {
					fmt.Println("Format: DROP TABLE <db>.<table>")
					continue
				}
				msg := models.QueryMessage{Type: models.QueryDropTable, DBName: dbTable[0], TableName: dbTable[1]}
				resp, err := handlerFromCLI(msg)
				printResp(resp, err)
			default:
				fmt.Printf("Unknown subcommand: %s\n", sub)
			}
		case "INSERT":
			if len(parts) < 3 {
				fmt.Println("Usage: INSERT <db>.<table> <json>")
				continue
			}
			dbTable := strings.Split(parts[1], ".")
			if len(dbTable) != 2 {
				fmt.Println("Format: <db>.<table>")
				continue
			}
			jsonStr := strings.Join(parts[2:], " ")
			var row models.Row
			if err := json.Unmarshal([]byte(jsonStr), &row); err != nil {
				fmt.Printf("Bad JSON: %v\n", err)
				continue
			}
			msg := models.QueryMessage{
				Type:      models.QueryInsert,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Row:       row,
			}
			resp, err := handlerFromCLI(msg)
			printResp(resp, err)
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
				jsonStr := strings.Join(parts[2:], " ")
				json.Unmarshal([]byte(jsonStr), &filters)
			}
			msg := models.QueryMessage{
				Type:      models.QuerySelect,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
			}
			resp, err := handlerFromCLI(msg)
			printResp(resp, err)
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
				fmt.Println("Format: <db>.<table>")
				continue
			}
			filters := make(models.Row)
			json.Unmarshal([]byte(parts[2]), &filters)
			updates := make(map[string]interface{})
			json.Unmarshal([]byte(parts[3]), &updates)
			msg := models.QueryMessage{
				Type:      models.QueryUpdate,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
				Updates:   updates,
			}
			resp, err := handlerFromCLI(msg)
			printResp(resp, err)
		case "DELETE":
			if len(parts) < 2 {
				fmt.Println("Usage: DELETE <db>.<table> [json_filters]")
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
				Type:      models.QueryDelete,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
			}
			resp, err := handlerFromCLI(msg)
			printResp(resp, err)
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
		case "SHARD":
			if len(parts) < 2 {
				fmt.Println("Usage: SHARD ENABLE <shard_key> | SHARD DISABLE")
				continue
			}
			sub := strings.ToUpper(parts[1])
			switch sub {
			case "ENABLE":
				if len(parts) < 3 {
					fmt.Println("Usage: SHARD ENABLE <shard_key>")
					continue
				}
				nodes := make([]string, 0)
				for _, s := range replicator.GetSlaves() {
					nodes = append(nodes, s.ID)
				}
				if len(nodes) < 2 {
					fmt.Println("Need at least 2 connected slaves for sharding")
					continue
				}
				sharder.Enable(parts[2], nodes)
				fmt.Printf("Sharding enabled on key '%s' across %d slaves\n", parts[2], len(nodes))
			case "DISABLE":
				sharder.Disable()
				fmt.Println("Sharding disabled. Full replication resumed.")
			default:
				fmt.Printf("Unknown subcommand: %s\n", sub)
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
			fmt.Printf("Columns:\n")
			for _, col := range tbl.Columns {
				fmt.Printf("  - %s (%s)\n", col.Name, col.Type)
			}
			if sharder.IsEnabled() {
				fmt.Printf("Sharding: enabled on key '%s'\n", sharder.ShardKey())
			}
		default:
			fmt.Printf("Unknown command: %s\n", cmd)
		}
	}
}

func handlerFromCLI(msg models.QueryMessage) (models.QueryResponse, error) {
	h := query.NewHandler(engine)
	resp, err := h.Handle(msg)
	if err == nil && resp.Success && msg.Type != models.QuerySelect {
		if sharder.IsEnabled() && msg.Type == models.QueryInsert && msg.Row != nil {
			if val, ok := msg.Row[sharder.ShardKey()]; ok {
				if nodeID, nodeErr := sharder.GetNode(val); nodeErr == nil && nodeID != "" {
					replicator.SendTo(nodeID, msg)
				} else {
					replicator.Broadcast(msg)
				}
			} else {
				replicator.Broadcast(msg)
			}
		} else {
			replicator.Broadcast(msg)
		}
		if saveErr := engine.Save(dataDir); saveErr != nil {
			fmt.Fprintf(os.Stderr, "Auto-save error: %v\n", saveErr)
		}
	}
	return resp, err
}

func printResp(resp models.QueryResponse, err error) {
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

func syncStateToSlave(host string, port int) {
	client := protocol.NewClient(host, port)
	for _, dbName := range engine.ListDatabases() {
		db, err := engine.GetDatabase(dbName)
		if err != nil {
			continue
		}
		msg := models.QueryMessage{
			Type:          models.QueryCreateDB,
			DBName:        dbName,
			IsReplication: true,
		}
		client.SendAndReceiveOnce(msg)

		for _, tbl := range db.Tables {
			msg := models.QueryMessage{
				Type:          models.QueryCreateTable,
				DBName:        dbName,
				TableName:     tbl.Name,
				Columns:       tbl.Columns,
				IsReplication: true,
			}
			client.SendAndReceiveOnce(msg)

			for _, row := range tbl.Rows {
				msg := models.QueryMessage{
					Type:          models.QueryInsert,
					DBName:        dbName,
					TableName:     tbl.Name,
					Row:           row,
					IsReplication: true,
				}
				client.SendAndReceiveOnce(msg)
			}
		}
	}
	fmt.Printf("State synced to slave at %s:%d\n", host, port)
}

func checkAlreadyPromoted() bool {
	candidates := []string{}
	for port := 9001; port <= 9010; port++ {
		candidates = append(candidates, fmt.Sprintf("localhost:%d", port))
	}
	if ph := os.Getenv("PROMOTED_HOST"); ph != "" {
		candidates = append(candidates, ph)
	}
	for _, addr := range candidates {
		host, portStr, err := net.SplitHostPort(addr)
		if err != nil {
			continue
		}
		port, _ := strconv.Atoi(portStr)
		client := protocol.NewClient(host, port)
		resp, err := client.SendAndReceiveOnce(models.QueryMessage{
			Type:     models.QueryHeartbeat,
			SenderID: "master-startup-check",
		})
		if err == nil && resp.Promoted {
			fmt.Printf("Detected promoted slave at %s.\n", addr)
			fmt.Print("Send comeback request to promoted slave? (y/n): ")
			scanner := bufio.NewScanner(os.Stdin)
			scanner.Scan()
			answer := strings.TrimSpace(strings.ToLower(scanner.Text()))
			if answer != "y" && answer != "yes" {
				fmt.Println("Comeback cancelled. Exiting.")
				return true
			}
			comebackClient := protocol.NewClient(host, port)
			comebackResp, err := comebackClient.SendAndReceiveOnce(models.QueryMessage{
				Type:     models.QueryComeback,
				SenderID: "master-reclaim",
			})
			if err != nil {
				fmt.Printf("Failed to communicate with promoted slave: %v\n", err)
				return true
			}
			if !comebackResp.Success {
				if strings.Contains(comebackResp.Error, "unknown query type") {
					fmt.Println("The promoted slave does not support the COMEBACK protocol.")
					fmt.Println("Stop the promoted slave, rebuild with the latest code, then restart and try again.")
				} else {
					fmt.Printf("Comeback rejected by promoted slave: %s\n", comebackResp.Error)
				}
				return true
			}
			fmt.Printf("Comeback approved! Received state from promoted slave.\n")
			if err := os.MkdirAll(dataDir, 0755); err != nil {
				fmt.Fprintf(os.Stderr, "Error creating data dir: %v\n", err)
				return true
			}
			for _, db := range comebackResp.Databases {
				path := filepath.Join(dataDir, db.Name+".json")
				data, err := json.MarshalIndent(db, "", "  ")
				if err != nil {
					fmt.Fprintf(os.Stderr, "Error marshaling database '%s': %v\n", db.Name, err)
					continue
				}
				if err := os.WriteFile(path, data, 0644); err != nil {
					fmt.Fprintf(os.Stderr, "Error writing database file '%s': %v\n", path, err)
				}
			}
			return false
		}
	}
	return false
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
