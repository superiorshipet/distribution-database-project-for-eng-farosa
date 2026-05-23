package models

type ColumnType string

const (
	TypeString ColumnType = "STRING"
	TypeInt    ColumnType = "INT"
	TypeFloat  ColumnType = "FLOAT"
	TypeBool   ColumnType = "BOOL"
)

type Column struct {
	Name     string     `json:"name"`
	Type     ColumnType `json:"type"`
	Nullable bool       `json:"nullable"`
}

type Row map[string]interface{}

type Table struct {
	Name    string   `json:"name"`
	Columns []Column `json:"columns"`
	Rows    []Row    `json:"rows"`
}

type Database struct {
	Name   string            `json:"name"`
	Tables map[string]*Table `json:"tables"`
}

type NodeRole string

const (
	RoleMaster NodeRole = "master"
	RoleSlave  NodeRole = "slave"
)

type NodeInfo struct {
	ID   string   `json:"id"`
	Role NodeRole `json:"role"`
	Host string   `json:"host"`
	Port int      `json:"port"`
}

type QueryType string

const (
	QueryCreateDB       QueryType = "CREATE_DB"
	QueryDropDB         QueryType = "DROP_DB"
	QueryCreateTable    QueryType = "CREATE_TABLE"
	QueryDropTable      QueryType = "DROP_TABLE"
	QueryInsert         QueryType = "INSERT"
	QuerySelect         QueryType = "SELECT"
	QueryUpdate         QueryType = "UPDATE"
	QueryDelete         QueryType = "DELETE"
	QueryReplicate      QueryType = "REPLICATE"
	QueryHeartbeat      QueryType = "HEARTBEAT"
	QueryHeartbeatResp  QueryType = "HEARTBEAT_RESP"
	QueryRegister       QueryType = "REGISTER"
	QueryRegisterResp   QueryType = "REGISTER_RESP"
	QueryPromote        QueryType = "PROMOTE"
	QueryComeback       QueryType = "COMEBACK"
	QueryMasterBack     QueryType = "MASTER_BACK"
	QueryListDBs        QueryType = "LIST_DBS"
	QueryListTables     QueryType = "LIST_TABLES"
)

type QueryMessage struct {
	Type         QueryType              `json:"type"`
	SenderID     string                 `json:"sender_id"`
	DBName       string                 `json:"db_name,omitempty"`
	TableName    string                 `json:"table_name,omitempty"`
	Columns      []Column               `json:"columns,omitempty"`
	Row          Row                    `json:"row,omitempty"`
	RowID        int                    `json:"row_id,omitempty"`
	Updates      map[string]interface{} `json:"updates,omitempty"`
	Filters      map[string]interface{} `json:"filters,omitempty"`
	SeqNumber    uint64                 `json:"seq_number,omitempty"`
	ForwardedBy  string                 `json:"forwarded_by,omitempty"`
	IsReplication bool                  `json:"is_replication,omitempty"`
	Status       string                 `json:"status,omitempty"`
	Error        string                 `json:"error,omitempty"`
}

type QueryResponse struct {
	Success   bool        `json:"success"`
	Message   string      `json:"message,omitempty"`
	Error     string      `json:"error,omitempty"`
	Rows      []Row       `json:"rows,omitempty"`
	Affected  int         `json:"affected,omitempty"`
	Promoted  bool        `json:"promoted,omitempty"`
	Peers     []NodeInfo  `json:"peers,omitempty"`
	Databases []*Database `json:"databases,omitempty"`
}
