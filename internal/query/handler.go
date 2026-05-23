package query

import (
	"fmt"

	"distributed-db-project/internal/storage"
	"distributed-db-project/pkg/models"
)

type Handler struct {
	engine *storage.Engine
}

func NewHandler(engine *storage.Engine) *Handler {
	return &Handler{engine: engine}
}

func (h *Handler) Handle(msg models.QueryMessage) (models.QueryResponse, error) {
	switch msg.Type {
	case models.QueryCreateDB:
		return h.handleCreateDB(msg)
	case models.QueryDropDB:
		return h.handleDropDB(msg)
	case models.QueryCreateTable:
		return h.handleCreateTable(msg)
	case models.QueryDropTable:
		return h.handleDropTable(msg)
	case models.QueryInsert:
		return h.handleInsert(msg)
	case models.QuerySelect:
		return h.handleSelect(msg)
	case models.QueryUpdate:
		return h.handleUpdate(msg)
	case models.QueryDelete:
		return h.handleDelete(msg)
	case models.QueryHeartbeat, models.QueryReplicate:
		return models.QueryResponse{Success: true, Message: "alive"}, nil
	case models.QueryListDBs:
		names := h.engine.ListDatabases()
		rows := make([]models.Row, 0, len(names))
		for _, name := range names {
			rows = append(rows, models.Row{"name": name})
		}
		return models.QueryResponse{Success: true, Rows: rows}, nil
	case models.QueryListTables:
		names, err := h.engine.ListTables(msg.DBName)
		if err != nil {
			return models.QueryResponse{Success: false, Error: err.Error()}, nil
		}
		rows := make([]models.Row, 0, len(names))
		for _, name := range names {
			rows = append(rows, models.Row{"name": name})
		}
		return models.QueryResponse{Success: true, Rows: rows}, nil
	default:
		return models.QueryResponse{}, fmt.Errorf("unknown query type: %s", msg.Type)
	}
}

func (h *Handler) handleCreateDB(msg models.QueryMessage) (models.QueryResponse, error) {
	if err := h.engine.CreateDatabase(msg.DBName); err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Message: fmt.Sprintf("database '%s' created", msg.DBName)}, nil
}

func (h *Handler) handleDropDB(msg models.QueryMessage) (models.QueryResponse, error) {
	if err := h.engine.DropDatabase(msg.DBName); err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Message: fmt.Sprintf("database '%s' dropped", msg.DBName)}, nil
}

func (h *Handler) handleCreateTable(msg models.QueryMessage) (models.QueryResponse, error) {
	if err := h.engine.CreateTable(msg.DBName, msg.TableName, msg.Columns); err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Message: fmt.Sprintf("table '%s' created", msg.TableName)}, nil
}

func (h *Handler) handleDropTable(msg models.QueryMessage) (models.QueryResponse, error) {
	if err := h.engine.DropTable(msg.DBName, msg.TableName); err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Message: fmt.Sprintf("table '%s' dropped", msg.TableName)}, nil
}

func (h *Handler) handleInsert(msg models.QueryMessage) (models.QueryResponse, error) {
	if err := h.engine.InsertRow(msg.DBName, msg.TableName, msg.Row); err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Message: "row inserted", Affected: 1}, nil
}

func (h *Handler) handleSelect(msg models.QueryMessage) (models.QueryResponse, error) {
	rows, err := h.engine.SelectRows(msg.DBName, msg.TableName, msg.Filters)
	if err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Rows: rows, Affected: len(rows)}, nil
}

func (h *Handler) handleUpdate(msg models.QueryMessage) (models.QueryResponse, error) {
	count, err := h.engine.UpdateRows(msg.DBName, msg.TableName, msg.Filters, msg.Updates)
	if err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Message: fmt.Sprintf("%d rows updated", count), Affected: count}, nil
}

func (h *Handler) handleDelete(msg models.QueryMessage) (models.QueryResponse, error) {
	count, err := h.engine.DeleteRows(msg.DBName, msg.TableName, msg.Filters)
	if err != nil {
		return models.QueryResponse{Success: false, Error: err.Error()}, nil
	}
	return models.QueryResponse{Success: true, Message: fmt.Sprintf("%d rows deleted", count), Affected: count}, nil
}
