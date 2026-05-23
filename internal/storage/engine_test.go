package storage

import (
	"testing"

	"distributed-db-project/pkg/models"
)

func TestCreateDatabase(t *testing.T) {
	e := New()
	err := e.CreateDatabase("testdb")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	err = e.CreateDatabase("testdb")
	if err == nil {
		t.Fatal("expected error for duplicate database")
	}
}

func TestCreateTable(t *testing.T) {
	e := New()
	e.CreateDatabase("testdb")
	cols := []models.Column{
		{Name: "id", Type: models.TypeInt},
		{Name: "name", Type: models.TypeString},
	}
	err := e.CreateTable("testdb", "users", cols)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	err = e.CreateTable("testdb", "users", cols)
	if err == nil {
		t.Fatal("expected error for duplicate table")
	}
	err = e.CreateTable("nonexistent", "users", cols)
	if err == nil {
		t.Fatal("expected error for nonexistent database")
	}
}

func TestCRUD(t *testing.T) {
	e := New()
	e.CreateDatabase("testdb")
	e.CreateTable("testdb", "users", []models.Column{
		{Name: "id", Type: models.TypeInt},
		{Name: "name", Type: models.TypeString},
		{Name: "city", Type: models.TypeString},
	})

	err := e.InsertRow("testdb", "users", models.Row{"id": 1, "name": "Alice", "city": "Cairo"})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	e.InsertRow("testdb", "users", models.Row{"id": 2, "name": "Bob", "city": "Assiut"})
	e.InsertRow("testdb", "users", models.Row{"id": 3, "name": "Charlie", "city": "Cairo"})

	rows, err := e.SelectRows("testdb", "users", nil)
	if err != nil {
		t.Fatalf("select all failed: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}

	rows, err = e.SelectRows("testdb", "users", models.Row{"city": "Cairo"})
	if err != nil {
		t.Fatalf("select with filter failed: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows with city=Cairo, got %d", len(rows))
	}

	count, err := e.UpdateRows("testdb", "users", models.Row{"city": "Cairo"}, models.Row{"city": "Alexandria"})
	if err != nil {
		t.Fatalf("update failed: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 updated rows, got %d", count)
	}

	count, err = e.DeleteRows("testdb", "users", models.Row{"city": "Assiut"})
	if err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 deleted row, got %d", count)
	}

	rows, _ = e.SelectRows("testdb", "users", nil)
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows after delete, got %d", len(rows))
	}
}

func TestDropDatabase(t *testing.T) {
	e := New()
	e.CreateDatabase("testdb")
	err := e.DropDatabase("testdb")
	if err != nil {
		t.Fatalf("drop failed: %v", err)
	}
	_, err = e.GetDatabase("testdb")
	if err == nil {
		t.Fatal("expected error after drop")
	}
}

func TestListDatabases(t *testing.T) {
	e := New()
	e.CreateDatabase("db1")
	e.CreateDatabase("db2")
	dbs := e.ListDatabases()
	if len(dbs) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(dbs))
	}
}

func TestRowCount(t *testing.T) {
	e := New()
	e.CreateDatabase("testdb")
	e.CreateTable("testdb", "items", []models.Column{{Name: "id", Type: models.TypeInt}})
	e.InsertRow("testdb", "items", models.Row{"id": 1})
	e.InsertRow("testdb", "items", models.Row{"id": 2})
	count, err := e.GetRowCount("testdb", "items")
	if err != nil {
		t.Fatalf("row count failed: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2, got %d", count)
	}
}
