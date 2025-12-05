package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/server"
	"github.com/spf13/cobra"
)

func getServerCmd() *cobra.Command {
	var pubPort, subPort int

	cmd := &cobra.Command{
		Use:   "server",
		Short: "tcp message broker service",
		Run: func(cmd *cobra.Command, _ []string) {
			srv, err := server.NewServer(server.Config{
				PubPort: pubPort,
				SubPort: subPort,
			})
			if err != nil {
				panic(err)
			}

			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()

			quit := make(chan os.Signal, 1)
			signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
			go func() {
				<-quit
				slog.Info("quit signal received")
				srv.Stop()
				cancel()
			}()

			// run server loop
			if err := srv.Start(ctx); err != nil {
				panic(err)
			}
		},
	}

	cmd.Flags().IntVarP(&pubPort, "publishers", "p", 8080, "publishers")
	cmd.Flags().IntVarP(&subPort, "subscribers", "s", 8081, "publishers")

	return cmd
}
