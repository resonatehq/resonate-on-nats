package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/resonatehq/resonate-on-nats/internal"
	"github.com/spf13/cobra"
)

var startCmd = &cobra.Command{
	Use:   "start",
	Short: "Start the Resonate server",
	RunE:  runStart,
}

func init() {
	startCmd.Flags().String("nats-url", nats.DefaultURL, "NATS server URL")
	startCmd.Flags().Int("partitions", 16, "Total number of partitions")
	startCmd.Flags().IntSlice("subscribe", nil, "Partition indices to handle (default: all)")
	startCmd.Flags().String("auth-token", "", "Bearer token for authentication (optional)")
	startCmd.Flags().Bool("debug", false, "Enable debug endpoints (debug.start, debug.stop, debug.reset, debug.tick, debug.snap)")
	rootCmd.AddCommand(startCmd)
}

func runStart(cmd *cobra.Command, args []string) error {
	natsURL, _ := cmd.Flags().GetString("nats-url")
	partitions, _ := cmd.Flags().GetInt("partitions")
	subscribe, _ := cmd.Flags().GetIntSlice("subscribe")
	authToken, _ := cmd.Flags().GetString("auth-token")
	debugFlag, _ := cmd.Flags().GetBool("debug")

	nc, err := nats.Connect(natsURL, nats.DrainTimeout(5*time.Second))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() {
		if err := nc.Drain(); err != nil {
			slog.Error("drain", "err", err)
		}
	}()

	js, err := nc.JetStream()
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}

	if err := internal.EnsureStream(nc, partitions); err != nil {
		return fmt.Errorf("ensure stream: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		quit := make(chan os.Signal, 1)
		signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
		<-quit
		cancel()
	}()

	fmt.Println("Server started. Press Ctrl+C to stop.")
	return internal.Serve(ctx, nc, js, partitions, subscribe, authToken, debugFlag)
}
