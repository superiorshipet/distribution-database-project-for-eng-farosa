package tests

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"distributed-db-project/internal/protocol"
	"distributed-db-project/internal/query"
	"distributed-db-project/internal/replication"
	"distributed-db-project/internal/storage"
	"distributed-db-project/pkg/models"
)

func startMaster(t *testing.T, host string, port int) (*protocol.Server, *storage.Engine) {
	engine := storage.New()
	handler := query.NewHandler(engine)
	server := protocol.NewServer(host, port, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
		switch msg.Type {
		case models.QueryRegister:
			return models.QueryResponse{Success: true, Message: "registered"}, nil
		default:
			return handler.Handle(msg)
		}
	})
	if err := server.Start(); err != nil {
		t.Fatalf("failed to start master: %v", err)
	}
	return server, engine
}

func startSlave(t *testing.T, host string, port int) *protocol.Server {
	engine := storage.New()
	handler := query.NewHandler(engine)
	server := protocol.NewServer(host, port, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
		if msg.IsReplication {
			return handler.Handle(msg)
		}
		switch msg.Type {
		case models.QueryHeartbeat:
			return models.QueryResponse{Success: true, Message: "alive"}, nil
		case models.QuerySelect:
			return handler.Handle(msg)
		default:
			return models.QueryResponse{}, fmt.Errorf("slave cannot handle writes")
		}
	})
	if err := server.Start(); err != nil {
		t.Fatalf("failed to start slave: %v", err)
	}
	return server
}

func TestFaultTolerance(t *testing.T) {
	masterHost := "localhost"
	masterPort := 19100
	slavePort := 19101

	masterEngine := storage.New()
	masterHandler := query.NewHandler(masterEngine)
	slaveEngine := storage.New()
	slaveHandler := query.NewHandler(slaveEngine)

	slaveServer := protocol.NewServer(masterHost, slavePort, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
		if msg.IsReplication {
			return slaveHandler.Handle(msg)
		}
		switch msg.Type {
		case models.QueryHeartbeat:
			return models.QueryResponse{Success: true, Message: "alive"}, nil
		case models.QuerySelect:
			return slaveHandler.Handle(msg)
		default:
			return models.QueryResponse{}, fmt.Errorf("slave cannot handle writes")
		}
	})
	if err := slaveServer.Start(); err != nil {
		t.Fatalf("failed to start slave: %v", err)
	}

	slaveClient := protocol.NewClient(masterHost, slavePort)

	masterServer := protocol.NewServer(masterHost, masterPort, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
		resp, err := masterHandler.Handle(msg)
		if err == nil && resp.Success {
			msg.IsReplication = true
			slaveClient.SendAndReceiveOnce(msg)
		}
		return resp, err
	})
	if err := masterServer.Start(); err != nil {
		t.Fatalf("failed to start master: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	masterClient := protocol.NewClient(masterHost, masterPort)

	resp, err := masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type:   models.QueryCreateDB,
		DBName: "shop",
	})
	if err != nil || !resp.Success {
		t.Fatalf("create db failed: %v, %s", err, resp.Error)
	}

	resp, err = masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    "shop",
		TableName: "customers",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "name", Type: models.TypeString},
		},
	})
	if err != nil || !resp.Success {
		t.Fatalf("create table failed: %v, %s", err, resp.Error)
	}

	resp, err = masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 1, "name": "Alice"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("insert failed: %v, %s", err, resp.Error)
	}

	resp, err = masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 2, "name": "Bob"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("insert 2 failed: %v, %s", err, resp.Error)
	}

	time.Sleep(300 * time.Millisecond)

	resp, err = slaveClient.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QuerySelect,
		DBName:    "shop",
		TableName: "customers",
	})
	if err != nil || !resp.Success {
		t.Fatalf("slave select before master down failed: %v, %s", err, resp.Error)
	}
	if len(resp.Rows) != 2 {
		t.Fatalf("expected 2 rows on slave, got %d", len(resp.Rows))
	}

	masterServer.Stop()
	time.Sleep(100 * time.Millisecond)

	resp, err = slaveClient.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QuerySelect,
		DBName:    "shop",
		TableName: "customers",
	})
	if err != nil {
		t.Fatalf("slave select after master down failed: %v", err)
	}
	if !resp.Success {
		t.Fatalf("slave select after master down rejected: %s", resp.Error)
	}
	if len(resp.Rows) != 2 {
		t.Fatalf("expected 2 rows on slave after master down, got %d", len(resp.Rows))
	}

	slaveServer.Stop()
}

func TestFullPipelineIntegration(t *testing.T) {
	masterHost := "localhost"
	masterPort := 19000
	slavePort := 19001

	masterServer, engine := startMaster(t, masterHost, masterPort)
	defer masterServer.Stop()

	slaveServer := startSlave(t, masterHost, slavePort)
	defer slaveServer.Stop()

	time.Sleep(200 * time.Millisecond)

	client := protocol.NewClient(masterHost, masterPort)

	resp, err := client.SendAndReceiveOnce(models.QueryMessage{
		Type:   models.QueryCreateDB,
		DBName: "shop",
	})
	if err != nil {
		t.Fatalf("create db failed: %v", err)
	}
	if !resp.Success {
		t.Fatalf("create db rejected: %s", resp.Error)
	}

	resp, err = client.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    "shop",
		TableName: "customers",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "name", Type: models.TypeString},
			{Name: "city", Type: models.TypeString},
		},
	})
	if err != nil {
		t.Fatalf("create table failed: %v", err)
	}
	if !resp.Success {
		t.Fatalf("create table rejected: %s", resp.Error)
	}

	resp, err = client.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 1, "name": "Alice", "city": "Cairo"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("insert failed: %v, %s", err, resp.Error)
	}

	resp, err = client.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 2, "name": "Bob", "city": "Alexandria"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("insert 2 failed: %v, %s", err, resp.Error)
	}

	resp, err = client.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QuerySelect,
		DBName:    "shop",
		TableName: "customers",
		Filters:   models.Row{"city": "Cairo"},
	})
	if err != nil {
		t.Fatalf("select failed: %v", err)
	}
	if !resp.Success {
		t.Fatalf("select rejected: %s", resp.Error)
	}
	if len(resp.Rows) != 1 {
		t.Fatalf("expected 1 row from Cairo, got %d", len(resp.Rows))
	}

	resp, err = client.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryUpdate,
		DBName:    "shop",
		TableName: "customers",
		Filters:   models.Row{"id": 1},
		Updates:   models.Row{"city": "Luxor"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("update failed: %v, %s", err, resp.Error)
	}
	if resp.Affected != 1 {
		t.Fatalf("expected 1 updated, got %d", resp.Affected)
	}

	resp, err = client.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryDelete,
		DBName:    "shop",
		TableName: "customers",
		Filters:   models.Row{"name": "Bob"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("delete failed: %v, %s", err, resp.Error)
	}
	if resp.Affected != 1 {
		t.Fatalf("expected 1 deleted, got %d", resp.Affected)
	}

	dbs := engine.ListDatabases()
	found := false
	for _, db := range dbs {
		if db == "shop" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("database 'shop' not found in storage engine")
	}

	resp, err = client.SendAndReceiveOnce(models.QueryMessage{
		Type:   models.QueryDropDB,
		DBName: "shop",
	})
	if err != nil || !resp.Success {
		t.Fatalf("drop db failed: %v, %s", err, resp.Error)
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

type failoverSlave struct {
	t              *testing.T
	engine         *storage.Engine
	handler        *query.Handler
	server         *protocol.Server
	replicator     *replication.Replicator
	promoted       bool
	knownPeers     []models.NodeInfo
	host           string
	port           int
}

func newFailoverSlave(t *testing.T, host string, port int) *failoverSlave {
	engine := storage.New()
	handler := query.NewHandler(engine)
	rep := replication.New()
	slave := &failoverSlave{
		t:          t,
		engine:     engine,
		handler:    handler,
		replicator: rep,
		host:       host,
		port:       port,
	}
	slave.server = protocol.NewServer(host, port, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
		if msg.IsReplication {
			return handler.Handle(msg)
		}
		switch msg.Type {
		case models.QueryHeartbeat:
			return models.QueryResponse{Success: true, Message: "alive", Promoted: slave.promoted}, nil
		case models.QueryRegister:
			if slave.promoted {
				slaveHost := msg.SenderID
				if h, ok := msg.Updates["host"]; ok {
					slaveHost = fmt.Sprintf("%v", h)
				}
				slavePort := 0
				if p, ok := msg.Updates["port"]; ok {
					fmt.Sscanf(fmt.Sprintf("%v", p), "%d", &slavePort)
				}
				rep.AddSlave(msg.SenderID, slaveHost, slavePort)
				return models.QueryResponse{Success: true, Message: "registered with promoted slave"}, nil
			}
			return models.QueryResponse{Success: false, Error: "slave not promoted"}, nil
		case models.QuerySelect:
			return handler.Handle(msg)
		default:
			if slave.promoted {
				resp, err := handler.Handle(msg)
				if err == nil && resp.Success {
					rep.Broadcast(msg)
				}
				return resp, err
			}
			return models.QueryResponse{}, fmt.Errorf("slave cannot handle writes")
		}
	})
	if err := slave.server.Start(); err != nil {
		t.Fatalf("failed to start slave on %s:%d: %v", host, port, err)
	}
	return slave
}

func TestFailoverWithPeerDiscovery(t *testing.T) {
	masterHost := "localhost"
	masterPort := 19200
	slave1Port := 19201
	slave2Port := 19202

	// Master: accepts registrations, returns peer list
	masterEngine := storage.New()
	masterHandler := query.NewHandler(masterEngine)
	masterReplicator := replication.New()

	masterServer := protocol.NewServer(masterHost, masterPort, func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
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
			masterReplicator.AddSlave(msg.SenderID, slaveHost, slavePort)
			var peers []models.NodeInfo
			for _, s := range masterReplicator.GetSlaves() {
				if s.ID != msg.SenderID {
					peers = append(peers, models.NodeInfo{
						ID:   s.ID,
						Host: s.Host,
						Port: s.Port,
					})
				}
			}
			return models.QueryResponse{Success: true, Message: "registered", Peers: peers}, nil
		default:
			resp, err := masterHandler.Handle(msg)
			if err == nil && resp.Success {
				msg.IsReplication = true
				// broadcast to slaves
				for _, s := range masterReplicator.GetSlaves() {
					c := protocol.NewClient(s.Host, s.Port)
					c.SendAndReceiveOnce(msg)
				}
			}
			return resp, err
		}
	})
	if err := masterServer.Start(); err != nil {
		t.Fatalf("failed to start master: %v", err)
	}
	defer masterServer.Stop()

	// Start slave1 and slave2
	slave1 := newFailoverSlave(t, masterHost, slave1Port)
	defer slave1.server.Stop()
	slave2 := newFailoverSlave(t, masterHost, slave2Port)
	defer slave2.server.Stop()

	time.Sleep(200 * time.Millisecond)

	masterClient := protocol.NewClient(masterHost, masterPort)

	// Step 1: Slaves must register BEFORE schema creation so they receive replication broadcasts
	slave1Client := protocol.NewClient(masterHost, masterPort)
	regResp, err := slave1Client.SendAndReceiveOnce(models.QueryMessage{
		Type:     models.QueryRegister,
		SenderID: "slave1",
		Updates: map[string]interface{}{
			"host": "localhost",
			"port": slave1Port,
		},
	})
	if err != nil || !regResp.Success {
		t.Fatalf("slave1 registration failed: %v, %s", err, regResp.Error)
	}
	if len(regResp.Peers) != 0 {
		t.Fatalf("slave1 expected 0 peers, got %d", len(regResp.Peers))
	}
	t.Logf("slave1 registered, peers: %v", regResp.Peers)
	slave1.knownPeers = regResp.Peers

	slave2Client := protocol.NewClient(masterHost, masterPort)
	regResp2, err := slave2Client.SendAndReceiveOnce(models.QueryMessage{
		Type:     models.QueryRegister,
		SenderID: "slave2",
		Updates: map[string]interface{}{
			"host": "localhost",
			"port": slave2Port,
		},
	})
	if err != nil || !regResp2.Success {
		t.Fatalf("slave2 registration failed: %v, %s", err, regResp2.Error)
	}
	if len(regResp2.Peers) != 1 {
		t.Fatalf("slave2 expected 1 peer, got %d", len(regResp2.Peers))
	}
	if regResp2.Peers[0].ID != "slave1" {
		t.Fatalf("expected peer 'slave1', got '%s'", regResp2.Peers[0].ID)
	}
	t.Logf("slave2 registered, peers: %v", regResp2.Peers)
	slave2.knownPeers = regResp2.Peers

	// Now create schema and data via master — slaves will get broadcasts
	resp, err := masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type:   models.QueryCreateDB,
		DBName: "shop",
	})
	if err != nil || !resp.Success {
		t.Fatalf("create db failed: %v, %s", err, resp.Error)
	}

	resp, err = masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryCreateTable,
		DBName:    "shop",
		TableName: "customers",
		Columns: []models.Column{
			{Name: "id", Type: models.TypeInt},
			{Name: "name", Type: models.TypeString},
		},
	})
	if err != nil || !resp.Success {
		t.Fatalf("create table failed: %v, %s", err, resp.Error)
	}

	// Insert data via master
	resp, err = masterClient.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 1, "name": "Alice"},
	})
	if err != nil || !resp.Success {
		t.Fatalf("insert failed: %v, %s", err, resp.Error)
	}

	time.Sleep(500 * time.Millisecond)

	// Verify both slaves have the data
	for _, s := range []struct{ port int; name string }{
		{slave1Port, "slave1"},
		{slave2Port, "slave2"},
	} {
		c := protocol.NewClient("localhost", s.port)
		sr, err := c.SendAndReceiveOnce(models.QueryMessage{
			Type:      models.QuerySelect,
			DBName:    "shop",
			TableName: "customers",
		})
		if err != nil {
			t.Fatalf("select on %s before failover failed: %v", s.name, err)
		}
		if !sr.Success {
			t.Fatalf("select on %s rejected: %s", s.name, sr.Error)
		}
		if len(sr.Rows) != 1 {
			t.Fatalf("expected 1 row on %s before failover, got %d: %+v", s.name, len(sr.Rows), sr.Rows)
		}
		t.Logf("%s has 1 row (Alice) before failover", s.name)
	}
	// Step 2: Master goes down
	masterServer.Stop()
	t.Log("Master stopped")

	// Step 3: Slave1 promotes itself — priority=1 means immediate promotion
	slave1.promoted = true
	t.Log("Slave1 is now PROMOTED")

	// Step 4: Slave2 discovers slave1 from knownPeers and registers with it
	peers := slave2.knownPeers
	if len(peers) == 0 {
		t.Fatal("slave2 has no known peers from master registration")
	}
	var promotedPeer *models.NodeInfo
	for i := range peers {
		p := &peers[i]
		if extractPriority(p.ID) < extractPriority("slave2") {
			promotedPeer = p
			break
		}
	}
	if promotedPeer == nil {
		t.Fatal("slave2 could not find a higher-priority peer")
	}
	t.Logf("Slave2 found higher-priority peer: %s (%s:%d)", promotedPeer.ID, promotedPeer.Host, promotedPeer.Port)

	regClient := protocol.NewClient(promotedPeer.Host, promotedPeer.Port)
	var regResp3 models.QueryResponse
	regResp3, err = regClient.SendAndReceiveOnce(models.QueryMessage{
		Type:     models.QueryRegister,
		SenderID: "slave2",
		Updates: map[string]interface{}{
			"host": "localhost",
			"port": slave2Port,
		},
	})
	if err != nil {
		t.Fatalf("slave2 registration with promoted slave1 failed: %v", err)
	}
	if !regResp3.Success {
		t.Fatalf("slave2 registration with promoted slave1 rejected: %s", regResp3.Error)
	}
	t.Logf("Slave2 registered with promoted slave1: %s", regResp3.Message)

	// Verify slave1's replicator now has slave2
	slaves := slave1.replicator.GetSlaves()
	if len(slaves) != 1 {
		t.Fatalf("expected 1 slave in promoted slave1's replicator, got %d", len(slaves))
	}
	if slaves[0].ID != "slave2" {
		t.Fatalf("expected slave2 in replicator, got %s", slaves[0].ID)
	}
	t.Logf("Promoted slave1 has slave2 in replicator")

	time.Sleep(500 * time.Millisecond)

	// Step 5: INSERT on promoted slave1 — must broadcast to slave2
	slave1Client2 := protocol.NewClient(slave1.host, slave1.port)
	insertResp, err := slave1Client2.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 2, "name": "Bob"},
	})
	if err != nil {
		t.Fatalf("insert on promoted slave1 failed: %v", err)
	}
	if !insertResp.Success {
		t.Fatalf("insert on promoted slave1 rejected: %s", insertResp.Error)
	}
	t.Log("INSERT on promoted slave1 succeeded")

	time.Sleep(500 * time.Millisecond)

	// Step 6: Verify slave2 received the broadcasted insert
	slave2Client2 := protocol.NewClient(slave2.host, slave2.port)
	selectResp, err := slave2Client2.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QuerySelect,
		DBName:    "shop",
		TableName: "customers",
	})
	if err != nil {
		t.Fatalf("select on slave2 failed: %v", err)
	}
	if !selectResp.Success {
		t.Fatalf("select on slave2 rejected: %s", selectResp.Error)
	}
	if len(selectResp.Rows) != 2 {
		t.Fatalf("expected 2 rows on slave2 after promoted insert, got %d", len(selectResp.Rows))
	}
	t.Logf("Slave2 has 2 rows: broadcast from promoted slave1 works")

	// Step 7: INSERT on promoted slave1 again, verify consistency across all nodes
	_, err = slave1Client2.SendAndReceiveOnce(models.QueryMessage{
		Type:      models.QueryInsert,
		DBName:    "shop",
		TableName: "customers",
		Row:       models.Row{"id": 3, "name": "Charlie"},
	})
	if err != nil {
		t.Fatalf("second insert on promoted slave1 failed: %v", err)
	}

	time.Sleep(500 * time.Millisecond)

	// Final verification: both slaves have all 3 rows
	for _, s := range []struct{ name string; port int }{
		{"slave1", slave1Port},
		{"slave2", slave2Port},
	} {
		c := protocol.NewClient("localhost", s.port)
		sr, err := c.SendAndReceiveOnce(models.QueryMessage{
			Type:      models.QuerySelect,
			DBName:    "shop",
			TableName: "customers",
		})
		if err != nil {
			t.Fatalf("select on %s failed: %v", s.name, err)
		}
		if !sr.Success {
			t.Fatalf("select on %s rejected: %s", s.name, sr.Error)
		}
		if len(sr.Rows) != 3 {
			t.Fatalf("expected 3 rows on %s after replication, got %d: %+v", s.name, len(sr.Rows), sr.Rows)
		}
		t.Logf("%s has 3 rows — replication from promoted master works", s.name)
	}
}
