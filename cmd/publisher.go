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

func getPublisherCmd() *cobra.Command {
	var port int

	cmd := &cobra.Command{
		Use:   "publisher",
		Short: "tcp publisher basic client",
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
			slog.Info("enter messages to publish (one per line)")

			errCh := make(chan error, 1)
			inputCh := make(chan string)

			// read user input from stdin
			go func() {
				scanner := bufio.NewScanner(os.Stdin)
				for scanner.Scan() {
					inputCh <- scanner.Text()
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
					slog.Info("shutting down publisher")
					return

				case line := <-inputCh:
					// send message to server (newline-delimited)
					if _, err := fmt.Fprintf(conn, "%s\n", line); err != nil {
						slog.Error("failed to send message", "error", err)
						return
					}
					slog.Info("message sent", "message", line)

				case err := <-errCh:
					if err == io.EOF {
						slog.Info("stdin closed")
					} else {
						slog.Error("error reading stdin", "error", err)
					}
					return
				}
			}
		},
	}

	cmd.Flags().IntVarP(&port, "port", "p", 8080, "port to write to")

	return cmd
}
