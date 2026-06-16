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
	"github.com/nats-io/nats.go/jetstream"
	"github.com/resonatehq/resonate-on-nats/internal"
	"github.com/spf13/cobra"
)

var serveCmd = &cobra.Command{
	Use:   "serve",
	Short: "Start the Resonate server",
	RunE:  runServe,
}

func init() {
	serveCmd.Flags().String("nats-url", nats.DefaultURL, "NATS server URL")
	serveCmd.Flags().Int("partitions", 16, "Total number of partitions")
	serveCmd.Flags().IntSlice("subscribe", nil, "Partition indices to handle (default: all)")
	serveCmd.Flags().Bool("debug", false, "Enable debug endpoints (debug.start, debug.stop, debug.reset, debug.tick, debug.snap)")
	rootCmd.AddCommand(serveCmd)
}

func runServe(cmd *cobra.Command, args []string) error {
	natsURL, _ := cmd.Flags().GetString("nats-url")
	partitions, _ := cmd.Flags().GetInt("partitions")
	subscribe, _ := cmd.Flags().GetIntSlice("subscribe")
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

	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}

	if err := internal.EnsureStream(js, partitions); err != nil {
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
	return internal.Serve(ctx, nc, js, natsURL, partitions, subscribe, debugFlag)
}
