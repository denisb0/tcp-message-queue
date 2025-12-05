package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
)

func RunPublisher(ctx context.Context, id string, br MessageBroker, conn net.Conn) error {
	eventsCh := make(chan broker.Event)
	if err := br.RegisterPublisher(id, eventsCh); err != nil {
		return fmt.Errorf("register publisher: %w", err)
	}
	defer br.UnregisterPublisher(id)

	messageCh := make(chan broker.Message)
	errCh := make(chan error, 1)

	// read from channel
	go func() {
		reader := bufio.NewReader(conn)
		for {
			messageStr, err := reader.ReadString('\n')
			if err != nil {
				errCh <- err
				return
			}
			message := broker.Message(trimNewline(messageStr))
			messageCh <- message
		}
	}()

	for {
		select {
		case <-ctx.Done():
			slog.Info("publisher context cancelled", "id", id)
			return ctx.Err()

		case event := <-eventsCh:
			slog.Debug("publisher received event", "id", id, "event", event)
			// event processing logic

		case message := <-messageCh:
			slog.Debug("publisher received message", "id", id, "message", message)

			if err := br.PublishMessage(message); err != nil {
				slog.Error("publisher publish error", "id", id)
			}

		case err := <-errCh:
			if err == io.EOF {
				slog.Info("publisher client disconnected", "id", id, "address", conn.RemoteAddr())
				err = nil
			} else {
				slog.Error("publisher read error", "id", id, "error", err)
			}
			return err
		}
	}
}

func trimNewline(s string) string {
	s = strings.TrimSuffix(s, "\n")
	s = strings.TrimSuffix(s, "\r")
	return s
}
