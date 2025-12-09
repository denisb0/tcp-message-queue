package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
)

func getSubscriberCmd() *cobra.Command {
	var port int

	cmd := &cobra.Command{
		Use:   "subscriber",
		Short: "tcp subscriber basic client",
		Run: func(cmd *cobra.Command, _ []string) {

			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()

			quit := make(chan os.Signal, 1)
			signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
			go func() {
				<-quit
				slog.Info("quit signal received")
				cancel()
			}()

			addr := fmt.Sprintf("localhost:%d", port)
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				slog.Error("failed to connect to server", "address", addr, "error", err)
				os.Exit(1)
			}
			defer conn.Close()

			slog.Info("connected to server", "address", addr)
			slog.Info("waiting for messages...")

			errCh := make(chan error, 1)
			messageCh := make(chan string)

			// read messages from connection
			go func() {
				scanner := bufio.NewScanner(conn)
				for scanner.Scan() {
					messageCh <- scanner.Text()
				}
				if err := scanner.Err(); err != nil {
					errCh <- err
				} else {
					errCh <- io.EOF
				}
			}()

			// main loop
			for {
				select {
				case <-ctx.Done():
					slog.Info("shutting down subscriber")
					return

				case message := <-messageCh:
					// output message to stdout
					fmt.Println(message)

				case err := <-errCh:
					if err == io.EOF {
						slog.Info("connection closed by server")
					} else {
						slog.Error("error reading from connection", "error", err)
					}
					return
				}
			}
		},
	}

	cmd.Flags().IntVarP(&port, "port", "p", 8081, "port to read from")

	return cmd
}
