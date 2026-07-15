package cmd

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/spf13/cobra"
)

var invokeCmd = &cobra.Command{
	Use:   "invoke <promise-id>",
	Short: "Invoke a function by creating a promise",
	Args:  cobra.ExactArgs(1),
	RunE:  runInvoke,
}

func init() {
	// No --origin flag: an invocation is its own lineage root, so its origin
	// is always derived from the promise id.
	invokeCmd.Flags().String("nats-url", nats.DefaultURL, "NATS server URL")
	invokeCmd.Flags().StringP("func", "f", "", "Function name (required)")
	invokeCmd.Flags().StringArray("arg", nil, "Function argument as JSON value (repeatable)")
	invokeCmd.Flags().String("json-args", "", "Function arguments as a JSON array (alternative to --arg)")
	invokeCmd.Flags().Int("version", 1, "Function version")
	invokeCmd.Flags().DurationP("timeout", "t", time.Hour, "Promise timeout duration")
	invokeCmd.Flags().String("target", "poll://any@default", "Invoke target address")
	invokeCmd.Flags().Duration("delay", 0, "Delay before execution")
	_ = invokeCmd.MarkFlagRequired("func")
	rootCmd.AddCommand(invokeCmd)
}

func runInvoke(cmd *cobra.Command, args []string) error {
	natsURL, _ := cmd.Flags().GetString("nats-url")

	// An invocation is its own lineage root: its origin is the promise id's
	// substring before the first ".". Workers derive the state partition from
	// the id the same way, so any other origin would strand the promise in a
	// partition nobody else looks at.
	origin, _, _ := strings.Cut(args[0], ".")

	funcName, _ := cmd.Flags().GetString("func")
	argStrs, _ := cmd.Flags().GetStringArray("arg")
	jsonArgs, _ := cmd.Flags().GetString("json-args")
	version, _ := cmd.Flags().GetInt("version")
	timeout, _ := cmd.Flags().GetDuration("timeout")
	target, _ := cmd.Flags().GetString("target")
	delay, _ := cmd.Flags().GetDuration("delay")

	// Build args array from either --arg or --json-args.
	var funcArgs []json.RawMessage
	if jsonArgs != "" {
		if err := json.Unmarshal([]byte(jsonArgs), &funcArgs); err != nil {
			return fmt.Errorf("--json-args: %w", err)
		}
	} else {
		funcArgs = make([]json.RawMessage, 0, len(argStrs))
		for _, a := range argStrs {
			funcArgs = append(funcArgs, json.RawMessage(a))
		}
	}

	// Encode func/args/version as base64(JSON) for param.data — the wire
	// format the SDK's codec produces and expects.
	type funcPayload struct {
		Func    string            `json:"func"`
		Args    []json.RawMessage `json:"args"`
		Version int               `json:"version"`
	}
	paramDataBytes, err := json.Marshal(funcPayload{Func: funcName, Args: funcArgs, Version: version})
	if err != nil {
		return err
	}
	paramData := base64.StdEncoding.EncodeToString(paramDataBytes)

	// The same tags the SDK stamps on a top-level rpc: the promise is its own
	// lineage origin, id-generation prefix, branch, and parent.
	tags := map[string]string{
		"resonate:target": target,
		"resonate:origin": origin,
		"resonate:prefix": args[0],
		"resonate:branch": args[0],
		"resonate:parent": args[0],
		"resonate:scope":  "global",
	}
	if delay > 0 {
		tags["resonate:delay"] = strconv.FormatInt(time.Now().Add(delay).UnixMilli(), 10)
	}

	type payload struct {
		ID        string            `json:"id"`
		TimeoutAt int64             `json:"timeoutAt"`
		Param     clientValue       `json:"param"`
		Tags      map[string]string `json:"tags"`
	}
	data, _ := json.Marshal(payload{
		ID:        args[0],
		TimeoutAt: time.Now().Add(timeout).UnixMilli(),
		Param:     clientValue{Data: paramData},
		Tags:      tags,
	})

	resp, err := send(natsURL, origin, Envelope{Kind: "promise.create", Data: data})
	return printResponse(resp, err)
}
