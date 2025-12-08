package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/buffer"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/server"
	"github.com/spf13/cobra"
)

func getServerCmd() *cobra.Command {
	var pubPort, subPort, brokerChanBufferSize, messageBufferSize int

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

			buf := buffer.NewBuffer(messageBufferSize)
			br := broker.NewBroker(buf, brokerChanBufferSize)
			go br.Run(ctx)
			// run server loop
			if err := srv.Start(ctx, br); err != nil {
				panic(err)
			}
		},
	}

	cmd.Flags().IntVarP(&pubPort, "publishers", "p", 8080, "publishers")
	cmd.Flags().IntVarP(&subPort, "subscribers", "s", 8081, "subscribers")
	cmd.Flags().IntVar(&brokerChanBufferSize, "chbuf", 10, "chbuf")
	cmd.Flags().IntVar(&messageBufferSize, "msgbuf", 100, "msgbuf")

	return cmd
}
