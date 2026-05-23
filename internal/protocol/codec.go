package protocol

import (
	"encoding/json"
	"net"
	"distributed-db-project/pkg/models"
)

func SendMessage(conn net.Conn, msg models.QueryMessage) error {
	return json.NewEncoder(conn).Encode(msg)
}

func ReadMessage(conn net.Conn) (models.QueryMessage, error) {
	var msg models.QueryMessage
	err := json.NewDecoder(conn).Decode(&msg)
	return msg, err
}

func SendResponse(conn net.Conn, resp models.QueryResponse) error {
	return json.NewEncoder(conn).Encode(resp)
}

func ReadResponse(conn net.Conn) (models.QueryResponse, error) {
	var resp models.QueryResponse
	err := json.NewDecoder(conn).Decode(&resp)
	return resp, err
}
