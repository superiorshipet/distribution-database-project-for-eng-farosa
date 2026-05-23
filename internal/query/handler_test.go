package query

import (
	"testing"

	"distributed-db-project/internal/storage"
	"distributed-db-project/pkg/models"
)

func TestQueryHandler(t *testing.T) {
	engine := storage.New()
	h := NewHandler(engine)

	resp, err := h.Handle(models.QueryMessage{Type: models.QueryCreateDB, DBName: "shop"})
	if err != nil || !resp.Success {
		t.Fatalf("create db failed: %v, %v", resp.Error, err)
	}

	resp, err = h.Handle(models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    "shop",
		TableName: "customers",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "name", Type: models.TypeString},
			{Name: "city", Type: models.TypeString},
		},
	})
	if err != nil || !resp.Success {
		t.Fatalf("create table failed: %v, %v", resp.Error, err)
	}

	resp, err = h.Handle(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 1, "name": "Alice", "city": "Cairo"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("insert failed: %v, %v", resp.Error, err)
	}

	resp, err = h.Handle(models.QueryMessage{
		Type:      models.QuerySelect,
		DBName:    "shop",
		TableName: "customers",
		Filters:   models.Row{"name": "Alice"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("select failed: %v, %v", resp.Error, err)
	}
	if len(resp.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(resp.Rows))
	}

	resp, err = h.Handle(models.QueryMessage{
		Type:      models.QueryDropTable,
		DBName:    "shop",
		TableName: "customers",
	})
	if err != nil || !resp.Success {
		t.Fatalf("drop table failed: %v, %v", resp.Error, err)
	}

	resp, err = h.Handle(models.QueryMessage{Type: models.QueryDropDB, DBName: "shop"})
	if err != nil || !resp.Success {
		t.Fatalf("drop db failed: %v, %v", resp.Error, err)
	}
}
