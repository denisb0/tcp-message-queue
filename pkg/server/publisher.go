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

func NewConnPublisher(id string, br MessageBroker, connReader io.Reader) func(context.Context) error {

	return func(ctx context.Context) error {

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
			defer close(messageCh)

			reader := bufio.NewReader(connReader)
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
				return fmt.Errorf("publisher context cancelled: %w", ctx.Err())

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
}

func trimNewline(s string) string {
	s = strings.TrimSuffix(s, "\n")
	s = strings.TrimSuffix(s, "\r")
	return s
}
