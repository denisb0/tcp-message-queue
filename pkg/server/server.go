package server

import (
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const serverType = "tcp"

type Config struct {
	PubPort int
	SubPort int
}

type Server struct {
	pubAddr        string
	subAddr        string
	stopCh         chan struct{}
	pubConnCounter int64 // for unique conn names
	subConnCounter int64 // for unique conn names
}

func NewServer(cfg Config) (*Server, error) {
	s := Server{
		pubAddr: fmt.Sprintf(":%d", cfg.PubPort),
		subAddr: fmt.Sprintf(":%d", cfg.SubPort),
		stopCh:  make(chan struct{}),
	}
	return &s, nil
}

func (s *Server) pubConnHandler(conn net.Conn) {
	defer conn.Close()
	atomic.AddInt64(&s.pubConnCounter, 1)
	slog.Info("new publisher connection accepted", "id", s.pubConnCounter, "address", conn.RemoteAddr().String())
}

func (s *Server) subConnHandler(conn net.Conn) {
	defer conn.Close()
	atomic.AddInt64(&s.subConnCounter, 1)
	slog.Info("new subscriber connection accepted", "id", s.subConnCounter, "address", conn.RemoteAddr().String())
}

func startConnectionListener(addr string, connHandler func(net.Conn), wg *sync.WaitGroup) (func(), error) {
	defer wg.Done()
	listener, err := net.Listen(serverType, addr)
	if err != nil {
		return func() {}, fmt.Errorf("failed to listen on %s: %v", addr, err)
	}
	closeFn := func() {
		listener.Close()
	}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				if netOpError, ok := err.(*net.OpError); ok && netOpError.Op == "accept" && netOpError.Net == "tcp" {
					// listener closed
					slog.Info("listener closed gracefully, shutting down accept loop.", "listener_address", addr)
					return
				}
				slog.Error("error accepting connection", "error", err.Error(), "listener_address", addr)
				continue
			}

			go connHandler(conn)
		}
	}()

	return closeFn, nil
}

func (s *Server) Start() error {
	wg := sync.WaitGroup{}
	wg.Add(2)
	stopPubListener, err := startConnectionListener(s.pubAddr, s.pubConnHandler, &wg)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", s.pubAddr, err)
	}
	stopSubListener, err := startConnectionListener(s.subAddr, s.subConnHandler, &wg)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", s.subAddr, err)
	}

	slog.Info("server started", "publishers address", s.pubAddr, "subscribers address", s.subAddr)

	<-s.stopCh

	// shutdown
	stopPubListener()
	stopSubListener()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("Port listeners closed.")
	case <-time.After(5 * time.Second):
		slog.Info("Graceful shutdown timeout: Listener(s) goroutine may be stuck.")
	}
	return nil
}

func (s *Server) Stop() {
	s.stopCh <- struct{}{}
}
