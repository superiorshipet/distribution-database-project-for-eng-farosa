package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	"distributed-db-project/pkg/models"
)

func valuesMatch(a, b interface{}) bool {
	av := fmt.Sprintf("%v", a)
	bv := fmt.Sprintf("%v", b)
	if av == bv {
		return true
	}
	af, errA := strconv.ParseFloat(av, 64)
	bf, errB := strconv.ParseFloat(bv, 64)
	if errA == nil && errB == nil && af == bf {
		return true
	}
	return false
}

type Engine struct {
	mu        sync.RWMutex
	databases map[string]*models.Database
	seqNum    atomic.Uint64
}

func New() *Engine {
	return &Engine{
		databases: make(map[string]*models.Database),
	}
}

func (e *Engine) NextSeq() uint64 {
	return e.seqNum.Add(1)
}

func (e *Engine) CreateDatabase(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.databases[name]; exists {
		return fmt.Errorf("database '%s' already exists", name)
	}
	e.databases[name] = &models.Database{
		Name:   name,
		Tables: make(map[string]*models.Table),
	}
	return nil
}

func (e *Engine) DropDatabase(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.databases[name]; !exists {
		return fmt.Errorf("database '%s' not found", name)
	}
	delete(e.databases, name)
	return nil
}

func (e *Engine) GetDatabase(name string) (*models.Database, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, exists := e.databases[name]
	if !exists {
		return nil, fmt.Errorf("database '%s' not found", name)
	}
	return db, nil
}

func (e *Engine) CreateTable(dbName string, tableName string, columns []models.Column) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	db, exists := e.databases[dbName]
	if !exists {
		return fmt.Errorf("database '%s' not found", dbName)
	}
	if _, exists := db.Tables[tableName]; exists {
		return fmt.Errorf("table '%s' already exists in database '%s'", tableName, dbName)
	}
	db.Tables[tableName] = &models.Table{
		Name:    tableName,
		Columns: columns,
		Rows:    make([]models.Row, 0),
	}
	return nil
}

func (e *Engine) DropTable(dbName string, tableName string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	db, exists := e.databases[dbName]
	if !exists {
		return fmt.Errorf("database '%s' not found", dbName)
	}
	if _, exists := db.Tables[tableName]; !exists {
		return fmt.Errorf("table '%s' not found in database '%s'", tableName, dbName)
	}
	delete(db.Tables, tableName)
	return nil
}

func (e *Engine) GetTable(dbName string, tableName string) (*models.Table, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, exists := e.databases[dbName]
	if !exists {
		return nil, fmt.Errorf("database '%s' not found", dbName)
	}
	tbl, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table '%s' not found in database '%s'", tableName, dbName)
	}
	return tbl, nil
}

func (e *Engine) InsertRow(dbName string, tableName string, row models.Row) error {
	tbl, err := e.GetTable(dbName, tableName)
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	tbl = e.databases[dbName].Tables[tableName]
	for _, col := range tbl.Columns {
		if _, exists := row[col.Name]; !exists {
			return fmt.Errorf("missing required column '%s'", col.Name)
		}
	}
	if idVal, hasID := row["id"]; hasID {
		for _, existing := range tbl.Rows {
			if existingVal, ok := existing["id"]; ok {
				if valuesMatch(idVal, existingVal) {
					return fmt.Errorf("duplicate key: row with id '%v' already exists", idVal)
				}
			}
		}
	}
	tbl.Rows = append(tbl.Rows, row)
	return nil
}

func (e *Engine) SelectRows(dbName string, tableName string, filters map[string]interface{}) ([]models.Row, error) {
	tbl, err := e.GetTable(dbName, tableName)
	if err != nil {
		return nil, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if len(filters) == 0 {
		result := make([]models.Row, len(tbl.Rows))
		copy(result, tbl.Rows)
		return result, nil
	}
	var result []models.Row
	for _, row := range tbl.Rows {
		matches := true
		for k, v := range filters {
			if rv, ok := row[k]; !ok || !valuesMatch(rv, v) {
				matches = false
				break
			}
		}
		if matches {
			result = append(result, row)
		}
	}
	return result, nil
}

func (e *Engine) UpdateRows(dbName string, tableName string, filters map[string]interface{}, updates map[string]interface{}) (int, error) {
	tbl, err := e.GetTable(dbName, tableName)
	if err != nil {
		return 0, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	tbl = e.databases[dbName].Tables[tableName]
	count := 0
	for i, row := range tbl.Rows {
		matches := true
		for k, v := range filters {
			if rv, ok := row[k]; !ok || !valuesMatch(rv, v) {
				matches = false
				break
			}
		}
		if matches {
			for k, v := range updates {
				tbl.Rows[i][k] = v
			}
			count++
		}
	}
	return count, nil
}

func (e *Engine) DeleteRows(dbName string, tableName string, filters map[string]interface{}) (int, error) {
	tbl, err := e.GetTable(dbName, tableName)
	if err != nil {
		return 0, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	tbl = e.databases[dbName].Tables[tableName]
	filtered := make([]models.Row, 0, len(tbl.Rows))
	for _, row := range tbl.Rows {
		matches := true
		for k, v := range filters {
			if rv, ok := row[k]; !ok || !valuesMatch(rv, v) {
				matches = false
				break
			}
		}
		if !matches {
			filtered = append(filtered, row)
		}
	}
	count := len(tbl.Rows) - len(filtered)
	tbl.Rows = filtered
	return count, nil
}

func (e *Engine) ListDatabases() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	names := make([]string, 0, len(e.databases))
	for name := range e.databases {
		names = append(names, name)
	}
	return names
}

func (e *Engine) ListTables(dbName string) ([]string, error) {
	db, err := e.GetDatabase(dbName)
	if err != nil {
		return nil, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	names := make([]string, 0, len(db.Tables))
	for name := range db.Tables {
		names = append(names, name)
	}
	return names, nil
}

func (e *Engine) GetAllDatabases() map[string]*models.Database {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := make(map[string]*models.Database)
	for k, v := range e.databases {
		result[k] = v
	}
	return result
}

func (e *Engine) Save(dataDir string) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return err
	}
	for name, db := range e.databases {
		path := filepath.Join(dataDir, name+".json")
		data, err := json.MarshalIndent(db, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(path, data, 0644); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) Load(dataDir string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(dataDir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var db models.Database
		if err := json.Unmarshal(data, &db); err != nil {
			return err
		}
		e.databases[db.Name] = &db
	}
	return nil
}

func (e *Engine) GetRowCount(dbName string, tableName string) (int, error) {
	tbl, err := e.GetTable(dbName, tableName)
	if err != nil {
		return 0, err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(tbl.Rows), nil
}
