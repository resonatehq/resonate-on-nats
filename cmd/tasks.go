package cmd

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

var tasksCmd = &cobra.Command{
	Use:   "tasks",
	Short: "Manage tasks",
}

func init() {
	addClientFlags(tasksCmd)

	tasksCmd.AddCommand(tasksGetCmd)
	tasksCmd.AddCommand(tasksCreateCmd)
	tasksCmd.AddCommand(tasksAcquireCmd)
	tasksCmd.AddCommand(tasksReleaseCmd)
	tasksCmd.AddCommand(tasksHeartbeatCmd)
	tasksCmd.AddCommand(tasksFulfillCmd)
	tasksCmd.AddCommand(tasksSuspendCmd)
	tasksCmd.AddCommand(tasksFenceCmd)
	tasksCmd.AddCommand(tasksHaltCmd)
	tasksCmd.AddCommand(tasksContinueCmd)

	// tasks create flags
	tasksCreateCmd.Flags().String("pid", "", "Process ID (required)")
	tasksCreateCmd.Flags().Duration("ttl", 30*time.Second, "Task lease TTL (required)")
	tasksCreateCmd.Flags().Duration("action-timeout", time.Hour, "Action promise timeout (required)")
	tasksCreateCmd.Flags().String("action-param-data", "", "Action promise param data")
	tasksCreateCmd.Flags().StringArray("action-param-header", nil, "Action promise param header (key=value, repeatable)")
	tasksCreateCmd.Flags().StringArray("action-tag", nil, "Action promise tag (key=value, repeatable)")
	_ = tasksCreateCmd.MarkFlagRequired("pid")
	_ = tasksCreateCmd.MarkFlagRequired("ttl")
	_ = tasksCreateCmd.MarkFlagRequired("action-timeout")

	// tasks acquire flags
	tasksAcquireCmd.Flags().Int("version", 0, "Task version (required)")
	tasksAcquireCmd.Flags().String("pid", "", "Process ID (required)")
	tasksAcquireCmd.Flags().Duration("ttl", 30*time.Second, "Task lease TTL (required)")
	_ = tasksAcquireCmd.MarkFlagRequired("version")
	_ = tasksAcquireCmd.MarkFlagRequired("pid")
	_ = tasksAcquireCmd.MarkFlagRequired("ttl")

	// tasks release flags
	tasksReleaseCmd.Flags().Int("version", 0, "Task version (required)")
	_ = tasksReleaseCmd.MarkFlagRequired("version")

	// tasks heartbeat flags
	tasksHeartbeatCmd.Flags().String("pid", "", "Process ID (required)")
	tasksHeartbeatCmd.Flags().StringArray("task", nil, "Task ref as id:version (repeatable, required)")
	_ = tasksHeartbeatCmd.MarkFlagRequired("pid")
	_ = tasksHeartbeatCmd.MarkFlagRequired("task")

	// tasks fulfill flags
	tasksFulfillCmd.Flags().Int("version", 0, "Task version (required)")
	tasksFulfillCmd.Flags().String("state", "", "Settlement state: resolved|rejected|rejected_canceled (required)")
	tasksFulfillCmd.Flags().String("value-data", "", "Value data")
	tasksFulfillCmd.Flags().StringArray("value-header", nil, "Value header (key=value, repeatable)")
	_ = tasksFulfillCmd.MarkFlagRequired("version")
	_ = tasksFulfillCmd.MarkFlagRequired("state")

	// tasks suspend flags
	tasksSuspendCmd.Flags().Int("version", 0, "Task version (required)")
	tasksSuspendCmd.Flags().StringArray("on", nil, "Promise ID to wait on (repeatable)")
	_ = tasksSuspendCmd.MarkFlagRequired("version")

	// tasks fence flags
	tasksFenceCmd.Flags().Int("version", 0, "Task version (required)")
	tasksFenceCmd.Flags().String("action", "", "Action envelope as raw JSON (required)")
	_ = tasksFenceCmd.MarkFlagRequired("version")
	_ = tasksFenceCmd.MarkFlagRequired("action")

	rootCmd.AddCommand(tasksCmd)
}

var tasksGetCmd = &cobra.Command{
	Use:   "get <id>",
	Short: "Get a task",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)
		data, _ := json.Marshal(map[string]string{"id": args[0]})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.get", Data: data})
		return printResponse(resp, err)
	},
}

var tasksCreateCmd = &cobra.Command{
	Use:   "create <id>",
	Short: "Create a task with an associated promise",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)

		pid, _ := cmd.Flags().GetString("pid")
		ttl, _ := cmd.Flags().GetDuration("ttl")
		actionTimeout, _ := cmd.Flags().GetDuration("action-timeout")
		paramData, _ := cmd.Flags().GetString("action-param-data")
		paramHeaders, _ := cmd.Flags().GetStringArray("action-param-header")
		tags, _ := cmd.Flags().GetStringArray("action-tag")

		timeoutAt := time.Now().Add(actionTimeout).UnixMilli()

		type actionData struct {
			ID        string            `json:"id"`
			TimeoutAt int64             `json:"timeoutAt"`
			Param     clientValue       `json:"param"`
			Tags      map[string]string `json:"tags"`
		}
		actionPayload, _ := json.Marshal(actionData{
			ID:        args[0],
			TimeoutAt: timeoutAt,
			Param:     clientValue{Headers: parseKeyValues(paramHeaders), Data: paramData},
			Tags:      parseKeyValues(tags),
		})
		action, _ := json.Marshal(clientAction{Kind: "promise.create", Data: actionPayload})

		type payload struct {
			PID    string          `json:"pid"`
			TTL    int64           `json:"ttl"`
			Action json.RawMessage `json:"action"`
		}
		data, _ := json.Marshal(payload{
			PID:    pid,
			TTL:    int64(ttl / time.Millisecond),
			Action: action,
		})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.create", Data: data})
		return printResponse(resp, err)
	},
}

var tasksAcquireCmd = &cobra.Command{
	Use:   "acquire <id>",
	Short: "Acquire a task",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)

		version, _ := cmd.Flags().GetInt("version")
		pid, _ := cmd.Flags().GetString("pid")
		ttl, _ := cmd.Flags().GetDuration("ttl")

		type payload struct {
			ID      string `json:"id"`
			Version int    `json:"version"`
			PID     string `json:"pid"`
			TTL     int64  `json:"ttl"`
		}
		data, _ := json.Marshal(payload{
			ID:      args[0],
			Version: version,
			PID:     pid,
			TTL:     int64(ttl / time.Millisecond),
		})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.acquire", Data: data})
		return printResponse(resp, err)
	},
}

var tasksReleaseCmd = &cobra.Command{
	Use:   "release <id>",
	Short: "Release a task",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)
		version, _ := cmd.Flags().GetInt("version")

		type payload struct {
			ID      string `json:"id"`
			Version int    `json:"version"`
		}
		data, _ := json.Marshal(payload{ID: args[0], Version: version})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.release", Data: data})
		return printResponse(resp, err)
	},
}

var tasksHeartbeatCmd = &cobra.Command{
	Use:   "heartbeat",
	Short: "Send a heartbeat for acquired tasks",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)

		pid, _ := cmd.Flags().GetString("pid")
		taskRefs, _ := cmd.Flags().GetStringArray("task")

		type taskItem struct {
			ID      string `json:"id"`
			Version int    `json:"version"`
		}
		items := make([]taskItem, 0, len(taskRefs))
		for _, ref := range taskRefs {
			id, ver, err := parseTaskRef(ref)
			if err != nil {
				return err
			}
			items = append(items, taskItem{ID: id, Version: ver})
		}

		type payload struct {
			PID   string     `json:"pid"`
			Tasks []taskItem `json:"tasks"`
		}
		data, _ := json.Marshal(payload{PID: pid, Tasks: items})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.heartbeat", Data: data})
		return printResponse(resp, err)
	},
}

var tasksFulfillCmd = &cobra.Command{
	Use:   "fulfill <id>",
	Short: "Fulfill a task by settling its promise",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)

		version, _ := cmd.Flags().GetInt("version")
		state, _ := cmd.Flags().GetString("state")
		valueData, _ := cmd.Flags().GetString("value-data")
		valueHeaders, _ := cmd.Flags().GetStringArray("value-header")

		type settleData struct {
			ID    string      `json:"id"`
			State string      `json:"state"`
			Value clientValue `json:"value"`
		}
		settlePayload, _ := json.Marshal(settleData{
			ID:    args[0],
			State: state,
			Value: clientValue{Headers: parseKeyValues(valueHeaders), Data: valueData},
		})
		action, _ := json.Marshal(clientAction{Kind: "promise.settle", Data: settlePayload})

		type payload struct {
			ID      string          `json:"id"`
			Version int             `json:"version"`
			Action  json.RawMessage `json:"action"`
		}
		data, _ := json.Marshal(payload{ID: args[0], Version: version, Action: action})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.fulfill", Data: data})
		return printResponse(resp, err)
	},
}

var tasksSuspendCmd = &cobra.Command{
	Use:   "suspend <id>",
	Short: "Suspend a task, waiting on promises",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)

		version, _ := cmd.Flags().GetInt("version")
		onPromises, _ := cmd.Flags().GetStringArray("on")

		type callbackData struct {
			Awaited string `json:"awaited"`
			Awaiter string `json:"awaiter"`
		}
		actions := make([]json.RawMessage, 0, len(onPromises))
		for _, promiseID := range onPromises {
			cbPayload, _ := json.Marshal(callbackData{Awaited: promiseID, Awaiter: args[0]})
			action, _ := json.Marshal(clientAction{Kind: "promise.register_callback", Data: cbPayload})
			actions = append(actions, action)
		}

		type payload struct {
			ID      string            `json:"id"`
			Version int               `json:"version"`
			Actions []json.RawMessage `json:"actions"`
		}
		data, _ := json.Marshal(payload{ID: args[0], Version: version, Actions: actions})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.suspend", Data: data})
		return printResponse(resp, err)
	},
}

var tasksFenceCmd = &cobra.Command{
	Use:   "fence <id>",
	Short: "Execute an action fenced by a task version",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)

		version, _ := cmd.Flags().GetInt("version")
		actionStr, _ := cmd.Flags().GetString("action")

		type payload struct {
			ID      string          `json:"id"`
			Version int             `json:"version"`
			Action  json.RawMessage `json:"action"`
		}
		data, _ := json.Marshal(payload{
			ID:      args[0],
			Version: version,
			Action:  json.RawMessage(actionStr),
		})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.fence", Data: data})
		return printResponse(resp, err)
	},
}

var tasksHaltCmd = &cobra.Command{
	Use:   "halt <id>",
	Short: "Halt a task",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)
		data, _ := json.Marshal(map[string]string{"id": args[0]})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.halt", Data: data})
		return printResponse(resp, err)
	},
}

var tasksContinueCmd = &cobra.Command{
	Use:   "continue <id>",
	Short: "Continue a halted task",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		natsURL, origin, authToken := getClientFlags(cmd)
		data, _ := json.Marshal(map[string]string{"id": args[0]})
		resp, err := send(natsURL, origin, authToken, Envelope{Kind: "task.continue", Data: data})
		return printResponse(resp, err)
	},
}

func parseTaskRef(s string) (id string, version int, err error) {
	idx := strings.LastIndex(s, ":")
	if idx < 0 {
		return "", 0, fmt.Errorf("invalid task ref %q: expected id:version", s)
	}
	v, err := strconv.Atoi(s[idx+1:])
	if err != nil {
		return "", 0, fmt.Errorf("invalid version in task ref %q: %w", s, err)
	}
	return s[:idx], v, nil
}
