package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
)

const serverType = "tcp"

type MessageBroker interface {
	RegisterPublisher(id string, eventsCh chan<- broker.Event) error
	UnregisterPublisher(id string) error
	RegisterSubscriber(id string, messagesCh chan<- broker.Message) error
	UnregisterSubscriber(id string) error
	PublishMessage(msg broker.Message) error
}

type Config struct {
	PubPort int
	SubPort int
}

type Server struct {
	pubAddr        string
	subAddr        string
	stopCh         chan struct{}
	pubConnCounter atomic.Int64 // for unique conn names
	subConnCounter atomic.Int64 // for unique conn names
}

func NewServer(cfg Config) (*Server, error) {
	s := Server{
		pubAddr: fmt.Sprintf(":%d", cfg.PubPort),
		subAddr: fmt.Sprintf(":%d", cfg.SubPort),
		stopCh:  make(chan struct{}),
	}
	return &s, nil
}

func (s *Server) pubConnHandler(ctx context.Context, conn net.Conn, br MessageBroker) {
	connID := s.pubConnCounter.Add(1)
	go func() {
		defer conn.Close()

		pubID := fmt.Sprintf("pub_%d", connID)
		slog.Info("new publisher connection accepted", "id", pubID, "address", conn.RemoteAddr().String())
		if err := RunPublisher(ctx, pubID, br, conn); err != nil {
			slog.Error("publisher error", "error", err.Error())
		}
	}()
}

func (s *Server) subConnHandler(ctx context.Context, conn net.Conn, br MessageBroker) {
	defer conn.Close()
	id := s.subConnCounter.Add(1)
	slog.Info("new subscriber connection accepted", "id", id, "address", conn.RemoteAddr().String())
}

func startConnectionListener(ctx context.Context, addr string, connHandler func(context.Context, net.Conn, MessageBroker), br MessageBroker, wg *sync.WaitGroup) (func(), error) {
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

			connHandler(ctx, conn, br)
		}
	}()

	return closeFn, nil
}

func (s *Server) Start(ctx context.Context) error {
	br := broker.NewBroker()

	wg := sync.WaitGroup{}
	wg.Add(2)
	stopPubListener, err := startConnectionListener(ctx, s.pubAddr, s.pubConnHandler, br, &wg)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", s.pubAddr, err)
	}
	stopSubListener, err := startConnectionListener(ctx, s.subAddr, s.subConnHandler, br, &wg)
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
