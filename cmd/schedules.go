package cmd

import (
	"encoding/json"
	"time"

	"github.com/spf13/cobra"
)

var schedulesCmd = &cobra.Command{
	Use:   "schedules",
	Short: "Manage schedules",
}

func init() {
	addClientFlags(schedulesCmd)

	schedulesCmd.AddCommand(schedulesGetCmd)
	schedulesCmd.AddCommand(schedulesCreateCmd)
	schedulesCmd.AddCommand(schedulesDeleteCmd)

	schedulesCreateCmd.Flags().String("cron", "", "Cron expression (required)")
	schedulesCreateCmd.Flags().String("promise-id", "", "Promise ID template (required)")
	schedulesCreateCmd.Flags().Duration("promise-timeout", time.Hour, "Promise timeout duration")
	schedulesCreateCmd.Flags().String("promise-param-data", "", "Promise param data")
	schedulesCreateCmd.Flags().StringArray("promise-param-header", nil, "Promise param header (key=value, repeatable)")
	schedulesCreateCmd.Flags().StringArray("promise-tag", nil, "Promise tag (key=value, repeatable)")
	_ = schedulesCreateCmd.MarkFlagRequired("cron")
	_ = schedulesCreateCmd.MarkFlagRequired("promise-id")

	rootCmd.AddCommand(schedulesCmd)
}

var schedulesGetCmd = &cobra.Command{
	Use:   "get <id>",
	Short: "Get a schedule",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)
		data, _ := json.Marshal(map[string]string{"id": args[0]})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "schedule.get", Data: data})
		return printResponse(resp, err)
	},
}

var schedulesCreateCmd = &cobra.Command{
	Use:   "create <id>",
	Short: "Create a schedule",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)

		cron, _ := cmd.Flags().GetString("cron")
		promiseID, _ := cmd.Flags().GetString("promise-id")
		promiseTimeout, _ := cmd.Flags().GetDuration("promise-timeout")
		paramData, _ := cmd.Flags().GetString("promise-param-data")
		paramHeaders, _ := cmd.Flags().GetStringArray("promise-param-header")
		tags, _ := cmd.Flags().GetStringArray("promise-tag")

		type payload struct {
			ID             string            `json:"id"`
			Cron           string            `json:"cron"`
			PromiseID      string            `json:"promiseId"`
			PromiseTimeout int64             `json:"promiseTimeout"`
			PromiseParam   clientValue       `json:"promiseParam"`
			PromiseTags    map[string]string `json:"promiseTags"`
		}

		data, _ := json.Marshal(payload{
			ID:             args[0],
			Cron:           cron,
			PromiseID:      promiseID,
			PromiseTimeout: int64(promiseTimeout / time.Millisecond),
			PromiseParam:   clientValue{Headers: parseKeyValues(paramHeaders), Data: paramData},
			PromiseTags:    parseKeyValues(tags),
		})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "schedule.create", Data: data})
		return printResponse(resp, err)
	},
}

var schedulesDeleteCmd = &cobra.Command{
	Use:   "delete <id>",
	Short: "Delete a schedule",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)
		data, _ := json.Marshal(map[string]string{"id": args[0]})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "schedule.delete", Data: data})
		return printResponse(resp, err)
	},
}
