package shard

import (
	"fmt"
	"hash/fnv"
	"sync"
)

type Config struct {
	mu       sync.RWMutex
	enabled  bool
	shardKey string
	nodes    []string
}

func New() *Config {
	return &Config{}
}

func (c *Config) Enable(shardKey string, nodes []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.enabled = true
	c.shardKey = shardKey
	c.nodes = nodes
}

func (c *Config) Disable() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.enabled = false
	c.shardKey = ""
	c.nodes = nil
}

func (c *Config) IsEnabled() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.enabled
}

func (c *Config) ShardKey() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.shardKey
}

func (c *Config) GetNode(shardValue interface{}) (string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.enabled || len(c.nodes) == 0 {
		return "", fmt.Errorf("sharding not enabled or no nodes")
	}
	hash := fnv.New32a()
	hash.Write([]byte(fmt.Sprintf("%v", shardValue)))
	idx := int(hash.Sum32()) % len(c.nodes)
	return c.nodes[idx], nil
}

func (c *Config) Nodes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	result := make([]string, len(c.nodes))
	copy(result, c.nodes)
	return result
}
