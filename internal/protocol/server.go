package protocol

import (
	"fmt"
	"net"
	"sync"

	"distributed-db-project/pkg/models"
)

type HandlerFunc func(conn net.Conn, msg models.QueryMessage) (models.QueryResponse, error)

type Server struct {
	host     string
	port     int
	listener net.Listener
	handler  HandlerFunc
	wg       sync.WaitGroup
}

func NewServer(host string, port int, handler HandlerFunc) *Server {
	return &Server{
		host:    host,
		port:    port,
		handler: handler,
	}
}

func (s *Server) Start() error {
	addr := fmt.Sprintf("%s:%d", s.host, s.port)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}
	s.listener = listener
	fmt.Printf("Server listening on %s\n", addr)
	go s.acceptLoop()
	return nil
}

func (s *Server) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			break
		}
		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()
	for {
		msg, err := ReadMessage(conn)
		if err != nil {
			break
		}
		resp, err := s.handler(conn, msg)
		if err != nil {
			resp = models.QueryResponse{
				Success: false,
				Error:   err.Error(),
			}
		}
		if sendErr := SendResponse(conn, resp); sendErr != nil {
			break
		}
	}
}

func (s *Server) Stop() {
	if s.listener != nil {
		s.listener.Close()
	}
	s.wg.Wait()
}

func (s *Server) Address() string {
	if s.listener == nil {
		return fmt.Sprintf("%s:%d", s.host, s.port)
	}
	return s.listener.Addr().String()
}
