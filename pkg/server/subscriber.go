package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
)

func SubscriberWorker(ctx context.Context, id string, br MessageBroker, connWriter io.Writer) error {

	messageCh, err := br.RegisterSubscriber(id)
	if err != nil {
		return fmt.Errorf("register subscriber error %w", err)
	}

	defer func() {
		if err := br.UnregisterSubscriber(id); err != nil {
			slog.Error("unregister subscriber error", "id", id, "err", err)
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("subscriber context cancelled: %w", ctx.Err())

		case message := <-messageCh:
			slog.Info("subscriber received message", "id", id, "message", message)

			_, err := connWriter.Write([]byte(message))
			if err != nil {
				return fmt.Errorf("subscriber write message error %w", err)
			}
		}
	}
}
