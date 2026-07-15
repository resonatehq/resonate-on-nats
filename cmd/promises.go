package cmd

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

var promisesCmd = &cobra.Command{
	Use:   "promises",
	Short: "Manage promises",
}

func init() {
	addClientFlags(promisesCmd)

	promisesCmd.AddCommand(promisesGetCmd)
	promisesCmd.AddCommand(promisesCreateCmd)
	promisesCmd.AddCommand(promisesRegisterCallbackCmd)
	promisesCmd.AddCommand(promisesRegisterListenerCmd)

	promisesCreateCmd.Flags().DurationP("timeout", "t", time.Hour, "Promise timeout duration")
	promisesCreateCmd.Flags().String("param-data", "", "Param data")
	promisesCreateCmd.Flags().StringArray("param-header", nil, "Param header (key=value, repeatable)")
	promisesCreateCmd.Flags().StringArray("tag", nil, "Tag (key=value, repeatable)")

	promisesRegisterListenerCmd.Flags().String("address", "", "Listener address (required)")
	_ = promisesRegisterListenerCmd.MarkFlagRequired("address")

	rootCmd.AddCommand(promisesCmd)
}

var promisesGetCmd = &cobra.Command{
	Use:   "get <id>",
	Short: "Get a promise",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin := getClientFlags(cmd)
		// Unless overridden, route to the promise's own state partition: the
		// origin is the id's lineage root (the substring before the first ".").
		if !cmd.Flags().Changed("origin") {
			origin, _, _ = strings.Cut(args[0], ".")
		}
		data, _ := json.Marshal(map[string]string{"id": args[0]})
		resp, err := send(natsURL, origin, Envelope{Kind: "promise.get", Data: data})
		return printResponse(resp, err)
	},
}

var promisesCreateCmd = &cobra.Command{
	Use:   "create <id>",
	Short: "Create a promise",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin := getClientFlags(cmd)

		timeout, _ := cmd.Flags().GetDuration("timeout")
		paramData, _ := cmd.Flags().GetString("param-data")
		paramHeaders, _ := cmd.Flags().GetStringArray("param-header")
		tags, _ := cmd.Flags().GetStringArray("tag")

		timeoutAt := time.Now().Add(timeout).UnixMilli()

		type payload struct {
			ID        string            `json:"id"`
			TimeoutAt int64             `json:"timeoutAt"`
			Param     clientValue       `json:"param"`
			Tags      map[string]string `json:"tags"`
		}

		data, _ := json.Marshal(payload{
			ID:        args[0],
			TimeoutAt: timeoutAt,
			Param:     clientValue{Headers: parseKeyValues(paramHeaders), Data: paramData},
			Tags:      parseKeyValues(tags),
		})
		resp, err := send(natsURL, origin, Envelope{Kind: "promise.create", Data: data})
		return printResponse(resp, err)
	},
}

var promisesRegisterCallbackCmd = &cobra.Command{
	Use:   "register-callback <awaited> <awaiter>",
	Short: "Register a callback on a promise",
	Args:  cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin := getClientFlags(cmd)
		data, _ := json.Marshal(map[string]string{"awaited": args[0], "awaiter": args[1]})
		resp, err := send(natsURL, origin, Envelope{Kind: "promise.register_callback", Data: data})
		return printResponse(resp, err)
	},
}

var promisesRegisterListenerCmd = &cobra.Command{
	Use:   "register-listener <awaited>",
	Short: "Register a listener on a promise",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin := getClientFlags(cmd)
		address, _ := cmd.Flags().GetString("address")
		data, _ := json.Marshal(map[string]string{"awaited": args[0], "address": address})
		resp, err := send(natsURL, origin, Envelope{Kind: "promise.register_listener", Data: data})
		return printResponse(resp, err)
	},
}
