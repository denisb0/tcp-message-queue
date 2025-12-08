package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
)

//go:generate go tool mockgen -source=server.go -destination=mock/server_mock.go -package=serverMock -typed

type MessageBroker interface {
	RegisterPublisher(id string) (<-chan broker.Event, error)
	UnregisterPublisher(id string) error
	RegisterSubscriber(id string) (<-chan broker.Message, error)
	UnregisterSubscriber(id string) error
	PublishMessage(msg broker.Message) error
}

const serverType = "tcp"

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

func newConnHandler(id int64, prefix string, br MessageBroker, worker func(context.Context, string, MessageBroker, io.ReadWriter) error) func(context.Context, net.Conn) {
	handlerID := fmt.Sprintf("%s_%d", prefix, id)
	return func(ctx context.Context, conn net.Conn) {
		go func() {
			defer func() {
				if err := conn.Close(); err != nil {
					slog.Error("error closing connection", "err", err, "id", handlerID)
				}
			}()

			if err := worker(ctx, handlerID, br, conn); err != nil {
				slog.Error("subscriber error", "err", err, "id", handlerID)
			}
		}()
	}
}

func startConnectionListener(ctx context.Context, addr string, connHandler func(context.Context, net.Conn), wg *sync.WaitGroup) (func(), error) {
	listener, err := net.Listen(serverType, addr)
	if err != nil {
		return func() {}, fmt.Errorf("failed to listen on %s: %v", addr, err)
	}
	closeFn := func() {
		listener.Close()
	}

	go func() {
		defer wg.Done()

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

			go connHandler(ctx, conn)
		}
	}()

	return closeFn, nil
}

func (s *Server) Start(ctx context.Context) error {
	br := broker.NewBroker()

	wg := sync.WaitGroup{}
	wg.Add(2)
	stopPubListener, err := startConnectionListener(ctx, s.pubAddr, newConnHandler(
		s.pubConnCounter.Add(1),
		"pub",
		br,
		func(ctx context.Context, id string, br MessageBroker, conn io.ReadWriter) error {
			return PublisherWorker(ctx, id, br, conn)
		},
	), &wg)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", s.pubAddr, err)
	}

	stopSubListener, err := startConnectionListener(ctx, s.subAddr, newConnHandler(
		s.subConnCounter.Add(1),
		"sub",
		br,
		func(ctx context.Context, id string, br MessageBroker, conn io.ReadWriter) error {
			return SubscriberWorker(ctx, id, br, conn)
		},
	), &wg)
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
