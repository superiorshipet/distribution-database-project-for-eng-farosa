package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"distributed-db-project/internal/protocol"
	"distributed-db-project/pkg/models"
)

func main() {
	masterHost := getEnv("MASTER_HOST", "localhost")
	masterPort := getEnvInt("MASTER_PORT", 9000)

	client := protocol.NewClient(masterHost, masterPort)

	conn, err := client.Connect()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Cannot connect to master at %s:%d: %v\n", masterHost, masterPort, err)
		os.Exit(1)
	}
	conn.Close()

	fmt.Printf("Connected to master at %s:%d\n", masterHost, masterPort)

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Println("\n=== Distributed DB - Remote Client ===")
	fmt.Println("Commands:")
	fmt.Println("  CREATE DB <name>")
	fmt.Println("  CREATE TABLE <db>.<table> (col1:type,col2:type,...)")
	fmt.Println("  DROP DB <name>")
	fmt.Println("  DROP TABLE <db>.<table>")
	fmt.Println("  INSERT <db>.<table> <json_row>")
	fmt.Println("  SELECT <db>.<table> [json_filters]")
	fmt.Println("  UPDATE <db>.<table> <json_filters> <json_updates>")
	fmt.Println("  DELETE <db>.<table> [json_filters]")
	fmt.Println("  EXIT")
	for {
		fmt.Print("\n> ")
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.Fields(line)
		cmd := strings.ToUpper(parts[0])

		switch cmd {
		case "EXIT", "QUIT":
			fmt.Println("Bye!")
			return
		case "CREATE":
			if len(parts) < 3 {
				fmt.Println("Usage: CREATE DB <name> or CREATE TABLE <db>.<table> (col:type,...)")
				continue
			}
			sub := strings.ToUpper(parts[1])
			switch sub {
			case "DB":
				sendAndPrint(client, models.QueryMessage{Type: models.QueryCreateDB, DBName: parts[2]})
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
				sendAndPrint(client, models.QueryMessage{
					Type:      models.QueryCreateTable,
					DBName:    dbTable[0],
					TableName: dbTable[1],
					Columns:   columns,
				})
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
				sendAndPrint(client, models.QueryMessage{Type: models.QueryDropDB, DBName: parts[2]})
			case "TABLE":
				dbTable := strings.Split(parts[2], ".")
				if len(dbTable) != 2 {
					fmt.Println("Format: <db>.<table>")
					continue
				}
				sendAndPrint(client, models.QueryMessage{Type: models.QueryDropTable, DBName: dbTable[0], TableName: dbTable[1]})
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
			sendAndPrint(client, models.QueryMessage{
				Type:      models.QueryInsert,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Row:       row,
			})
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
			resp := sendAndPrint(client, models.QueryMessage{
				Type:      models.QuerySelect,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
			})
			if resp.Success && len(resp.Rows) > 0 {
				for i, row := range resp.Rows {
					b, _ := json.MarshalIndent(row, "  ", "  ")
					fmt.Printf("[%d] %s\n", i+1, string(b))
				}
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
			sendAndPrint(client, models.QueryMessage{
				Type:      models.QueryUpdate,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
				Updates:   updates,
			})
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
			sendAndPrint(client, models.QueryMessage{
				Type:      models.QueryDelete,
				DBName:    dbTable[0],
				TableName: dbTable[1],
				Filters:   filters,
			})
		default:
			fmt.Printf("Unknown: %s\n", cmd)
		}
	}
}

func sendAndPrint(client *protocol.Client, msg models.QueryMessage) models.QueryResponse {
	resp, err := client.SendAndReceiveOnce(msg)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return resp
	}
	if resp.Success {
		fmt.Printf("OK: %s (affected: %d)\n", resp.Message, resp.Affected)
	} else {
		fmt.Printf("FAILED: %s\n", resp.Error)
	}
	return resp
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
