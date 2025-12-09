package main

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"
)

var (
	rootCmd = &cobra.Command{
		Use:   "tcp-message-queue",
		Short: "run message queue server",
	}
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	slog.SetDefault(logger)

	rootCmd.AddCommand(
		getServerCmd(),
		getPublisherCmd(),
		getSubscriberCmd(),
	)

	if err := rootCmd.Execute(); err != nil {
		panic(fmt.Errorf("rootCmd.Execute: %w", err))
	}

}
