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
			slog.Info("subscriber context cancelled", "ctx_err", ctx.Err())
			return nil

		case message := <-messageCh:
			_, err := connWriter.Write([]byte(message + "\n")) // newline delimited to follow the same format as publish receiver
			if err != nil {
				slog.Info("subscriber write failed, disconnecting", "id", id, "err", err)
				return fmt.Errorf("subscriber write message error %w", err)
			}
			slog.Info("subscriber received message", "id", id, "message", message)
		}
	}
}
