package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/resonatehq/resonate-on-nats/internal"
	"github.com/spf13/cobra"
)

var devCmd = &cobra.Command{
	Use:   "dev",
	Short: "Start the Resonate server in ephemeral dev mode (embedded NATS, fresh store)",
	RunE:  runDev,
}

func init() {
	devCmd.Flags().Int("partitions", 1, "Total number of partitions")
	devCmd.Flags().IntSlice("subscribe", nil, "Partition indices to handle (default: all)")
	devCmd.Flags().String("auth-token", "", "Bearer token for authentication (optional)")
	devCmd.Flags().Bool("debug", true, "Enable debug endpoints")
	devCmd.Flags().Int("port", 4222, "Port for the embedded NATS server")
	rootCmd.AddCommand(devCmd)
}

func runDev(cmd *cobra.Command, args []string) error {
	partitions, _ := cmd.Flags().GetInt("partitions")
	subscribe, _ := cmd.Flags().GetIntSlice("subscribe")
	authToken, _ := cmd.Flags().GetString("auth-token")
	debugFlag, _ := cmd.Flags().GetBool("debug")
	port, _ := cmd.Flags().GetInt("port")

	storeDir, err := os.MkdirTemp("", "resonate-dev-*")
	if err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}
	defer os.RemoveAll(storeDir)

	srv, err := natsserver.NewServer(&natsserver.Options{
		JetStream: true,
		StoreDir:  storeDir,
		Port:      port,
		NoLog:     true,
		// NoSigs:    true,
	})
	if err != nil {
		return fmt.Errorf("new nats server: %w", err)
	}
	go srv.Start()
	defer srv.Shutdown()

	if !srv.ReadyForConnections(5 * time.Second) {
		return fmt.Errorf("embedded NATS server not ready")
	}

	nc, err := nats.Connect(srv.ClientURL(), nats.DrainTimeout(5*time.Second))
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

	fmt.Println("Resonate dev server started (embedded NATS, fresh store).")
	fmt.Println("Debug endpoints enabled. Press Ctrl+C to stop.")
	return internal.Serve(ctx, nc, js, partitions, subscribe, authToken, debugFlag)
}
