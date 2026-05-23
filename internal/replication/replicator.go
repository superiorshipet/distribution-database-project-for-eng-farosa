package replication

import (
	"fmt"
	"sync"
	"time"

	"distributed-db-project/internal/protocol"
	"distributed-db-project/pkg/models"
)

type SlaveInfo struct {
	ID        string
	Host      string
	Port      int
	Conn      *protocol.Client
	SeqNumber uint64
	Connected bool
}

type Replicator struct {
	mu     sync.RWMutex
	slaves map[string]*SlaveInfo
}

func New() *Replicator {
	return &Replicator{
		slaves: make(map[string]*SlaveInfo),
	}
}

func (r *Replicator) AddSlave(id, host string, port int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.slaves[id] = &SlaveInfo{
		ID:        id,
		Host:      host,
		Port:      port,
		Conn:      protocol.NewClient(host, port),
		Connected: true,
	}
	fmt.Printf("Slave registered: %s (%s:%d)\n", id, host, port)
}

func (r *Replicator) RemoveSlave(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.slaves, id)
	fmt.Printf("Slave removed: %s\n", id)
}

func (r *Replicator) GetSlaves() []*SlaveInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := make([]*SlaveInfo, 0, len(r.slaves))
	for _, s := range r.slaves {
		list = append(list, s)
	}
	return list
}

func (r *Replicator) GetSlave(id string) *SlaveInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.slaves[id]
}

func (r *Replicator) SendTo(id string, msg models.QueryMessage) {
	msg.IsReplication = true
	slave := r.GetSlave(id)
	if slave == nil || !slave.Connected {
		return
	}
	go func(s *SlaveInfo) {
		resp, err := s.Conn.SendAndReceiveOnce(msg)
		if err != nil {
			fmt.Printf("SendTo slave %s failed: %v\n", id, err)
			r.mu.Lock()
			if s, ok := r.slaves[id]; ok {
				s.Connected = false
			}
			r.mu.Unlock()
		} else if !resp.Success {
			fmt.Printf("SendTo slave %s rejected: %s\n", id, resp.Error)
		}
	}(slave)
}

func (r *Replicator) Broadcast(msg models.QueryMessage) {
	msg.IsReplication = true
	r.mu.RLock()
	defer r.mu.RUnlock()
	for id, slave := range r.slaves {
		if !slave.Connected {
			continue
		}
		go func(sid string, s *SlaveInfo) {
			_, err := s.Conn.SendAndReceiveOnce(msg)
			if err != nil {
				r.mu.Lock()
				if s, ok := r.slaves[sid]; ok {
					s.Connected = false
				}
				r.mu.Unlock()
			}
		}(id, slave)
	}
}

func (r *Replicator) StartHeartbeatChecker(interval time.Duration, onFailure func(id string)) {
	ticker := time.NewTicker(interval)
	go func() {
		for range ticker.C {
			r.mu.RLock()
			for id, slave := range r.slaves {
				if !slave.Connected {
					continue
				}
				msg := models.QueryMessage{
					Type:     models.QueryHeartbeat,
					SenderID: "master",
				}
				resp, err := slave.Conn.SendAndReceiveOnce(msg)
				if err != nil || !resp.Success {
					r.mu.RUnlock()
					fmt.Printf("Heartbeat failed for slave %s\n", id)
					r.mu.Lock()
					if s, ok := r.slaves[id]; ok {
						s.Connected = false
					}
					r.mu.Unlock()
					if onFailure != nil {
						onFailure(id)
					}
					r.mu.RLock()
				}
			}
			r.mu.RUnlock()
		}
	}()
}
