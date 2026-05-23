package main

import (
	"encoding/json"
	"fmt"
	"os"

	"distributed-db-project/internal/protocol"
	"distributed-db-project/pkg/models"
)

func main() {
	masterHost := getEnv("MASTER_HOST", "localhost")
	masterPort := getEnvInt("MASTER_PORT", 9000)

	client := protocol.NewClient(masterHost, masterPort)

	dbName := "ecommerce"
	send(client, models.QueryMessage{Type: models.QueryCreateDB, DBName: dbName})

	send(client, models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    dbName,
		TableName: "customers",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "name", Type: models.TypeString},
			{Name: "email", Type: models.TypeString},
			{Name: "phone", Type: models.TypeString},
			{Name: "city", Type: models.TypeString},
			{Name: "joined_at", Type: models.TypeString},
		},
	})

	send(client, models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    dbName,
		TableName: "products",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "name", Type: models.TypeString},
			{Name: "category", Type: models.TypeString},
			{Name: "price", Type: models.TypeFloat},
			{Name: "stock", Type: models.TypeInt},
		},
	})

	send(client, models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    dbName,
		TableName: "orders",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "customer_id", Type: models.TypeInt},
			{Name: "total", Type: models.TypeFloat},
			{Name: "status", Type: models.TypeString},
			{Name: "created_at", Type: models.TypeString},
		},
	})

	send(client, models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    dbName,
		TableName: "order_items",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "order_id", Type: models.TypeInt},
			{Name: "product_id", Type: models.TypeInt},
			{Name: "quantity", Type: models.TypeInt},
			{Name: "unit_price", Type: models.TypeFloat},
		},
	})

	customers := []models.Row{
		{"id": 1, "name": "Alice Ahmed", "email": "alice@example.com", "phone": "01000000001", "city": "Cairo", "joined_at": "2023-01-15"},
		{"id": 2, "name": "Bob Youssef", "email": "bob@example.com", "phone": "01000000002", "city": "Alexandria", "joined_at": "2023-02-20"},
		{"id": 3, "name": "Charlie Mansour", "email": "charlie@example.com", "phone": "01000000003", "city": "Cairo", "joined_at": "2023-03-10"},
		{"id": 4, "name": "Dina Karim", "email": "dina@example.com", "phone": "01000000004", "city": "Assiut", "joined_at": "2023-04-05"},
		{"id": 5, "name": "Eman Saeed", "email": "eman@example.com", "phone": "01000000005", "city": "Luxor", "joined_at": "2023-05-12"},
		{"id": 6, "name": "Fady Nour", "email": "fady@example.com", "phone": "01000000006", "city": "Cairo", "joined_at": "2023-06-01"},
		{"id": 7, "name": "Ghada Hassan", "email": "ghada@example.com", "phone": "01000000007", "city": "Alexandria", "joined_at": "2023-07-18"},
		{"id": 8, "name": "Hany Gamal", "email": "hany@example.com", "phone": "01000000008", "city": "Assiut", "joined_at": "2023-08-22"},
		{"id": 9, "name": "Ibrahim Zaki", "email": "ibrahim@example.com", "phone": "01000000009", "city": "Luxor", "joined_at": "2023-09-14"},
		{"id": 10, "name": "Mona Sharif", "email": "mona@example.com", "phone": "01000000010", "city": "Cairo", "joined_at": "2023-10-30"},
	}
	for _, c := range customers {
		send(client, models.QueryMessage{Type: models.QueryInsert, DBName: dbName, TableName: "customers", Row: c})
	}

	products := []models.Row{
		{"id": 1, "name": "Laptop", "category": "Electronics", "price": 25000.00, "stock": 50},
		{"id": 2, "name": "Smartphone", "category": "Electronics", "price": 12000.00, "stock": 100},
		{"id": 3, "name": "Headphones", "category": "Electronics", "price": 1500.00, "stock": 200},
		{"id": 4, "name": "T-Shirt", "category": "Clothing", "price": 300.00, "stock": 500},
		{"id": 5, "name": "Jeans", "category": "Clothing", "price": 800.00, "stock": 300},
		{"id": 6, "name": "Sneakers", "category": "Footwear", "price": 2000.00, "stock": 150},
		{"id": 7, "name": "Coffee Maker", "category": "Home", "price": 3500.00, "stock": 80},
		{"id": 8, "name": "Desk Lamp", "category": "Home", "price": 600.00, "stock": 120},
		{"id": 9, "name": "Notebook", "category": "Stationery", "price": 50.00, "stock": 1000},
		{"id": 10, "name": "Backpack", "category": "Accessories", "price": 1200.00, "stock": 90},
	}
	for _, p := range products {
		send(client, models.QueryMessage{Type: models.QueryInsert, DBName: dbName, TableName: "products", Row: p})
	}

	orders := []models.Row{
		{"id": 1, "customer_id": 1, "total": 26500.00, "status": "delivered", "created_at": "2024-01-10"},
		{"id": 2, "customer_id": 2, "total": 13500.00, "status": "delivered", "created_at": "2024-01-15"},
		{"id": 3, "customer_id": 1, "total": 4100.00, "status": "shipped", "created_at": "2024-02-01"},
		{"id": 4, "customer_id": 3, "total": 300.00, "status": "pending", "created_at": "2024-02-10"},
		{"id": 5, "customer_id": 5, "total": 3700.00, "status": "delivered", "created_at": "2024-02-20"},
		{"id": 6, "customer_id": 4, "total": 1200.00, "status": "shipped", "created_at": "2024-03-05"},
		{"id": 7, "customer_id": 7, "total": 8200.00, "status": "pending", "created_at": "2024-03-12"},
		{"id": 8, "customer_id": 6, "total": 26500.00, "status": "delivered", "created_at": "2024-03-18"},
	}
	for _, o := range orders {
		send(client, models.QueryMessage{Type: models.QueryInsert, DBName: dbName, TableName: "orders", Row: o})
	}

	orderItems := []models.Row{
		{"id": 1, "order_id": 1, "product_id": 1, "quantity": 1, "unit_price": 25000.00},
		{"id": 2, "order_id": 1, "product_id": 10, "quantity": 1, "unit_price": 1200.00},
		{"id": 3, "order_id": 1, "product_id": 9, "quantity": 6, "unit_price": 50.00},
		{"id": 4, "order_id": 2, "product_id": 2, "quantity": 1, "unit_price": 12000.00},
		{"id": 5, "order_id": 2, "product_id": 3, "quantity": 1, "unit_price": 1500.00},
		{"id": 6, "order_id": 3, "product_id": 7, "quantity": 1, "unit_price": 3500.00},
		{"id": 7, "order_id": 3, "product_id": 8, "quantity": 1, "unit_price": 600.00},
		{"id": 8, "order_id": 4, "product_id": 4, "quantity": 1, "unit_price": 300.00},
		{"id": 9, "order_id": 5, "product_id": 7, "quantity": 1, "unit_price": 3500.00},
		{"id": 10, "order_id": 5, "product_id": 9, "quantity": 4, "unit_price": 50.00},
		{"id": 11, "order_id": 6, "product_id": 10, "quantity": 1, "unit_price": 1200.00},
		{"id": 12, "order_id": 7, "product_id": 1, "quantity": 1, "unit_price": 25000.00},
		{"id": 13, "order_id": 7, "product_id": 5, "quantity": 4, "unit_price": 800.00},
		{"id": 14, "order_id": 8, "product_id": 1, "quantity": 1, "unit_price": 25000.00},
		{"id": 15, "order_id": 8, "product_id": 10, "quantity": 1, "unit_price": 1200.00},
	}
	for _, oi := range orderItems {
		send(client, models.QueryMessage{Type: models.QueryInsert, DBName: dbName, TableName: "order_items", Row: oi})
	}

	fmt.Println("Seed data loaded successfully!")
	fmt.Println("Database: ecommerce")
	fmt.Println("Tables: customers (10), products (10), orders (8), order_items (15)")
}

func send(client *protocol.Client, msg models.QueryMessage) {
	resp, err := client.SendAndReceiveOnce(msg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		return
	}
	if !resp.Success {
		b, _ := json.Marshal(msg)
		fmt.Fprintf(os.Stderr, "Failed: %s | msg: %s\n", resp.Error, string(b))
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
