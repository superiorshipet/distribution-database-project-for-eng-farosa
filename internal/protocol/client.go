package protocol

import (
	"fmt"
	"net"
	"time"

	"distributed-db-project/pkg/models"
)

type Client struct {
	host string
	port int
}

func NewClient(host string, port int) *Client {
	return &Client{host: host, port: port}
}

func (c *Client) Connect() (net.Conn, error) {
	addr := fmt.Sprintf("%s:%d", c.host, c.port)
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("cannot connect to %s: %w", addr, err)
	}
	return conn, nil
}

func (c *Client) SendAndReceive(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error) {
	if err := SendMessage(conn, msg); err != nil {
		return models.QueryResponse{}, err
	}
	return ReadResponse(conn)
}

func (c *Client) SendAndReceiveOnce(msg models.QueryMessage) (models.QueryResponse, error) {
	conn, err := c.Connect()
	if err != nil {
		return models.QueryResponse{}, err
	}
	defer conn.Close()
	return c.SendAndReceive(conn, msg)
}
