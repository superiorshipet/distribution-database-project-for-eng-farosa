package main

import (
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"

	"distributed-db-project/internal/protocol"
	"distributed-db-project/pkg/models"
)

var (
	mu           sync.Mutex
	masterClient *protocol.Client
	masterHost   string
	masterPort   int
	connected    bool
)

//go:embed dashboard.html
var dashboardHTML embed.FS

func main() {
	port := "8080"
	if p := os.Getenv("GUI_PORT"); p != "" {
		port = p
	}

	http.HandleFunc("/", serveDashboard)
	http.HandleFunc("/api/connect", handleConnect)
	http.HandleFunc("/api/disconnect", handleDisconnect)
	http.HandleFunc("/api/query", handleQuery)
	http.HandleFunc("/api/status", handleStatus)
	http.HandleFunc("/api/listslaves", handleListSlaves)
	http.HandleFunc("/api/schema", handleSchema)

	fmt.Printf("GUI Dashboard: http://localhost:%s\n", port)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		fmt.Fprintf(os.Stderr, "GUI server error: %v\n", err)
		os.Exit(1)
	}
}

func serveDashboard(w http.ResponseWriter, r *http.Request) {
	tmpl, err := template.ParseFS(dashboardHTML, "dashboard.html")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	tmpl.Execute(w, nil)
}

type connectRequest struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

func handleConnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}

	var req connectRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": "invalid JSON"})
		return
	}

	mu.Lock()
	defer mu.Unlock()

	if req.Host == "" {
		req.Host = "localhost"
	}
	if req.Port == 0 {
		req.Port = 9000
	}

	client := protocol.NewClient(req.Host, req.Port)
	_, err := client.SendAndReceiveOnce(models.QueryMessage{
		Type: models.QueryHeartbeat,
	})
	if err != nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": fmt.Sprintf("cannot connect: %v", err)})
		return
	}

	masterClient = client
	masterHost = req.Host
	masterPort = req.Port
	connected = true

	writeJSON(w, map[string]interface{}{"success": true, "message": fmt.Sprintf("Connected to %s:%d", req.Host, req.Port)})
}

func handleDisconnect(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()
	masterClient = nil
	connected = false
	writeJSON(w, map[string]interface{}{"success": true, "message": "disconnected"})
}

func handleStatus(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()

	if !connected || masterClient == nil {
		writeJSON(w, map[string]interface{}{
			"connected": false,
			"host":      "",
			"port":      0,
		})
		return
	}

	resp, err := masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type: models.QueryHeartbeat,
	})
	status := map[string]interface{}{
		"connected": err == nil,
		"host":      masterHost,
		"port":      masterPort,
	}
	if err == nil {
		status["master_alive"] = true
		status["promoted"] = resp.Promoted
	} else {
		status["master_alive"] = false
		connected = false
	}
	writeJSON(w, status)
}

type queryRequest struct {
	Query string `json:"query"`
}

func handleQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}

	mu.Lock()
	client := masterClient
	mu.Unlock()

	if client == nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": "not connected"})
		return
	}

	var req queryRequest
	body, _ := io.ReadAll(r.Body)
	json.Unmarshal(body, &req)

	query := strings.TrimSpace(req.Query)
	if query == "" {
		writeJSON(w, map[string]interface{}{"success": false, "error": "empty query"})
		return
	}

	msg, err := parseQuery(query)
	if err != nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": err.Error()})
		return
	}

	resp, gerr := client.SendAndReceiveOnce(msg)
	if gerr != nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": fmt.Sprintf("connection error: %v", gerr)})
		return
	}

	result := map[string]interface{}{
		"success":  resp.Success,
		"message":  resp.Message,
		"error":    resp.Error,
		"affected": resp.Affected,
	}
	if resp.Success && len(resp.Rows) > 0 {
		var rows []map[string]interface{}
		for _, row := range resp.Rows {
			rows = append(rows, row)
		}
		result["rows"] = rows
	}
	writeJSON(w, result)
}

func handleListSlaves(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	client := masterClient
	mu.Unlock()

	if client == nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": "not connected", "slaves": []string{}})
		return
	}

	resp, err := client.SendAndReceiveOnce(models.QueryMessage{
		Type: models.QuerySelect,
		DBName: "__status__",
	})
	if err != nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": fmt.Sprintf("connection error: %v", err), "slaves": []string{}})
		return
	}

	slaves := []map[string]interface{}{}
	if resp.Success {
		for _, peer := range resp.Peers {
			slaves = append(slaves, map[string]interface{}{
				"id": peer.ID, "host": peer.Host, "port": peer.Port,
			})
		}
	}
	writeJSON(w, map[string]interface{}{"success": true, "slaves": slaves})
}

func handleSchema(w http.ResponseWriter, r *http.Request) {
	dbName := r.URL.Query().Get("db")
	tableName := r.URL.Query().Get("table")
	if dbName == "" || tableName == "" {
		writeJSON(w, map[string]interface{}{"success": false, "error": "need db and table params"})
		return
	}

	mu.Lock()
	client := masterClient
	mu.Unlock()
	if client == nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": "not connected"})
		return
	}

	resp, err := client.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QuerySelect,
		DBName:    dbName,
		TableName: tableName,
	})
	if err != nil {
		writeJSON(w, map[string]interface{}{"success": false, "error": err.Error()})
		return
	}

	cols := []string{}
	if resp.Success && len(resp.Rows) > 0 {
		for k := range resp.Rows[0] {
			cols = append(cols, k)
		}
	}
	writeJSON(w, map[string]interface{}{
		"success":  resp.Success,
		"columns":  cols,
		"rowCount": resp.Affected,
		"message":  resp.Message,
	})
}

func writeJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}

func parseQuery(query string) (models.QueryMessage, error) {
	parts := strings.Fields(query)
	if len(parts) == 0 {
		return models.QueryMessage{}, fmt.Errorf("empty query")
	}

	cmd := strings.ToUpper(parts[0])
	switch cmd {
	case "LIST":
		if len(parts) < 2 {
			return models.QueryMessage{}, fmt.Errorf("usage: LIST DBS | LIST TABLES <db>")
		}
		sub := strings.ToUpper(parts[1])
		switch sub {
		case "DBS":
			return models.QueryMessage{Type: models.QueryListDBs}, nil
		case "TABLES":
			if len(parts) < 3 {
				return models.QueryMessage{}, fmt.Errorf("usage: LIST TABLES <db>")
			}
			return models.QueryMessage{Type: models.QueryListTables, DBName: parts[2]}, nil
		}
	case "SELECT":
		if len(parts) < 2 {
			return models.QueryMessage{}, fmt.Errorf("usage: SELECT <db>.<table> [filters]")
		}
		dbTable := strings.Split(parts[1], ".")
		if len(dbTable) != 2 {
			return models.QueryMessage{}, fmt.Errorf("format: <db>.<table>")
		}
		var filters models.Row
		if len(parts) > 2 {
			json.Unmarshal([]byte(strings.Join(parts[2:], " ")), &filters)
		}
		return models.QueryMessage{
			Type: models.QuerySelect, DBName: dbTable[0], TableName: dbTable[1], Filters: filters,
		}, nil
	case "INSERT":
		if len(parts) < 3 {
			return models.QueryMessage{}, fmt.Errorf("usage: INSERT <db>.<table> <json>")
		}
		dbTable := strings.Split(parts[1], ".")
		if len(dbTable) != 2 {
			return models.QueryMessage{}, fmt.Errorf("format: <db>.<table>")
		}
		var row models.Row
		if err := json.Unmarshal([]byte(strings.Join(parts[2:], " ")), &row); err != nil {
			return models.QueryMessage{}, fmt.Errorf("bad JSON: %v", err)
		}
		return models.QueryMessage{Type: models.QueryInsert, DBName: dbTable[0], TableName: dbTable[1], Row: row}, nil
	case "UPDATE":
		if len(parts) < 4 {
			return models.QueryMessage{}, fmt.Errorf("usage: UPDATE <db>.<table> <filters> <updates>")
		}
		dbTable := strings.Split(parts[1], ".")
		if len(dbTable) != 2 {
			return models.QueryMessage{}, fmt.Errorf("format: <db>.<table>")
		}
		var filters, updates map[string]interface{}
		json.Unmarshal([]byte(parts[2]), &filters)
		json.Unmarshal([]byte(parts[3]), &updates)
		return models.QueryMessage{
			Type: models.QueryUpdate, DBName: dbTable[0], TableName: dbTable[1],
			Filters: filters, Updates: updates,
		}, nil
	case "DELETE":
		if len(parts) < 2 {
			return models.QueryMessage{}, fmt.Errorf("usage: DELETE <db>.<table> [filters]")
		}
		dbTable := strings.Split(parts[1], ".")
		if len(dbTable) != 2 {
			return models.QueryMessage{}, fmt.Errorf("format: <db>.<table>")
		}
		var filters models.Row
		if len(parts) > 2 {
			json.Unmarshal([]byte(strings.Join(parts[2:], " ")), &filters)
		}
		return models.QueryMessage{Type: models.QueryDelete, DBName: dbTable[0], TableName: dbTable[1], Filters: filters}, nil
	case "CREATE":
		if len(parts) < 3 {
			return models.QueryMessage{}, fmt.Errorf("usage: CREATE DB <name> or CREATE TABLE <db>.<table> <cols>")
		}
		sub := strings.ToUpper(parts[1])
		switch sub {
		case "DB":
			return models.QueryMessage{Type: models.QueryCreateDB, DBName: parts[2]}, nil
		case "TABLE":
			if len(parts) < 4 {
				return models.QueryMessage{}, fmt.Errorf("usage: CREATE TABLE <db>.<table> (col1:type,...)")
			}
			dbTable := strings.Split(parts[2], ".")
			if len(dbTable) != 2 {
				return models.QueryMessage{}, fmt.Errorf("format: <db>.<table>")
			}
			colsDef := strings.Trim(parts[3], "()")
			columns := make([]models.Column, 0)
			for _, spec := range strings.Split(colsDef, ",") {
				cs := strings.SplitN(strings.TrimSpace(spec), ":", 2)
				if len(cs) != 2 {
					continue
				}
				columns = append(columns, models.Column{
					Name: strings.TrimSpace(cs[0]),
					Type: models.ColumnType(strings.ToUpper(strings.TrimSpace(cs[1]))),
				})
			}
			return models.QueryMessage{Type: models.QueryCreateTable, DBName: dbTable[0], TableName: dbTable[1], Columns: columns}, nil
		}
	case "DROP":
		if len(parts) < 3 {
			return models.QueryMessage{}, fmt.Errorf("usage: DROP DB <name> or DROP TABLE <db>.<table>")
		}
		sub := strings.ToUpper(parts[1])
		switch sub {
		case "DB":
			return models.QueryMessage{Type: models.QueryDropDB, DBName: parts[2]}, nil
		case "TABLE":
			dbTable := strings.Split(parts[2], ".")
			if len(dbTable) != 2 {
				return models.QueryMessage{}, fmt.Errorf("format: <db>.<table>")
			}
			return models.QueryMessage{Type: models.QueryDropTable, DBName: dbTable[0], TableName: dbTable[1]}, nil
		}
	case "SHOW":
		if len(parts) < 2 {
			return models.QueryMessage{}, fmt.Errorf("usage: SHOW <db>.<table>")
		}
		dbTable := strings.Split(parts[1], ".")
		if len(dbTable) != 2 {
			return models.QueryMessage{}, fmt.Errorf("format: <db>.<table>")
		}
		return models.QueryMessage{Type: models.QuerySelect, DBName: dbTable[0], TableName: dbTable[1]}, nil
	case "PROMOTE":
		return models.QueryMessage{Type: models.QueryPromote}, nil
	}
	return models.QueryMessage{}, fmt.Errorf("unknown command: %s", cmd)
}
