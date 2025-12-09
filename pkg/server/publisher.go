package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
)

func PublisherWorker(ctx context.Context, id string, br MessageBroker, connReader io.Reader) error {

	eventsCh, err := br.RegisterPublisher(id)
	if err != nil {
		return fmt.Errorf("register publisher error %w", err)
	}

	defer func() {
		if err := br.UnregisterPublisher(id); err != nil {
			slog.Error("unregister publisher error", "id", id, "err", err)
		}
	}()

	messageCh := make(chan broker.Message)
	errCh := make(chan error, 1)

	// unblocking read from channel
	go func() {
		reader := bufio.NewReader(connReader)
		for {
			messageStr, err := reader.ReadString('\n')
			if err != nil {
				errCh <- err
				return
			}
			messageStr = strings.TrimSpace(messageStr)
			if messageStr == "" {
				continue
			}
			messageCh <- broker.Message(messageStr)
		}
	}()

	for {
		select {
		case <-ctx.Done():
			slog.Info("publisher context cancelled", "ctx_err", ctx.Err())
			return nil

		case event := <-eventsCh:
			slog.Info("publisher received event", "id", id, "event", event)
			// event processing logic

		case message := <-messageCh:
			slog.Info("publisher received message", "id", id, "message", message)

			if err := br.PublishMessage(message); err != nil {
				slog.Error("publisher publish error", "id", id)
			}
		case err := <-errCh:
			if err == io.EOF {
				slog.Info("publisher client disconnected", "id", id)
				err = nil
			} else {
				err = fmt.Errorf("connection read error %w", err)
			}
			return err
		}
	}
}
