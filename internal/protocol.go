package internal

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
)

func newCorrID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

const Version = "2026-04-01"

type Value struct {
	Headers map[string]string `json:"headers,omitempty"`
	Data    string            `json:"data,omitempty"`
}

func (v *Value) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) {
		return errors.New("value cannot be null")
	}
	type alias Value
	return json.Unmarshal(b, (*alias)(v))
}

type Tags map[string]string

func (t *Tags) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) {
		return errors.New("tags cannot be null")
	}
	type innerMap map[string]string
	return json.Unmarshal(b, (*innerMap)(t))
}

type Promise struct {
	ID        string            `json:"id"`
	State     string            `json:"state"`
	Param     Value             `json:"param"`
	Value     Value             `json:"value"`
	Tags      map[string]string `json:"tags"`
	TimeoutAt int64             `json:"timeoutAt"`
	CreatedAt int64             `json:"createdAt"`
	SettledAt *int64            `json:"settledAt,omitempty"`
}

func (p *Promise) IsPending() bool {
	return p.State == "pending"
}

func (p *Promise) IsSettled() bool {
	return p.State != "pending"
}

func (p *Promise) HasTarget() bool {
	return p.Tags != nil && p.Tags["resonate:target"] != ""
}

func (p *Promise) IsTimer() bool {
	return p.Tags != nil && p.Tags["resonate:timer"] == "true"
}

type Task struct {
	ID      string   `json:"id"`
	State   string   `json:"state"`
	Version int      `json:"version"`
	Resumes []string `json:"resumes"`
	TTL     *int64   `json:"ttl,omitempty"`
	PID     *string  `json:"pid,omitempty"`
}

type Schedule struct {
	ID             string            `json:"id"`
	Cron           string            `json:"cron"`
	PromiseID      string            `json:"promiseId"`
	PromiseTimeout int64             `json:"promiseTimeout"`
	PromiseParam   Value             `json:"promiseParam"`
	PromiseTags    map[string]string `json:"promiseTags"`
	CreatedAt      int64             `json:"createdAt"`
	NextRunAt      int64             `json:"nextRunAt"`
	LastRunAt      *int64            `json:"lastRunAt,omitempty"`
}

type RequestHead struct {
	CorrID    string `json:"corrId"                        validate:"required"`
	Version   string `json:"version"                       validate:"required"`
	Origin    string `json:"resonate:origin,omitempty"`
	DebugTime *int64 `json:"resonate:debug_time,omitempty" validate:"omitempty,min=0"`
}

type ResponseHead struct {
	CorrID  string `json:"corrId"`
	Status  int    `json:"status"`
	Version string `json:"version"`
}

type RawRequest struct {
	Kind string          `json:"kind"`
	Head RequestHead     `json:"head"`
	Data json.RawMessage `json:"data"`
}

type PromiseGetData struct {
	ID string `json:"id" validate:"required"`
}

// Validate implements validatable; PromiseGetData has no cross-field rules.
func (d *PromiseGetData) Validate(*RequestHead) error { return nil }

type PromiseCreateData struct {
	ID        string `json:"id"        validate:"required,no_null_bytes"`
	TimeoutAt *int64 `json:"timeoutAt" validate:"required,min=0"`
	Param     Value  `json:"param"`
	Tags      Tags   `json:"tags"`
}

// Validate rejects a promise whose resonate:origin tag conflicts with the
// origin of the enclosing request.
func (d *PromiseCreateData) Validate(head *RequestHead) error {
	if head.Origin != "" && d.Tags["resonate:origin"] != "" && head.Origin != d.Tags["resonate:origin"] {
		return errors.New("resonate:origin tag does not match request origin")
	}
	return nil
}

type PromiseSettleData struct {
	ID    string `json:"id"    validate:"required"`
	State string `json:"state" validate:"required,oneof=resolved rejected rejected_canceled"`
	Value Value  `json:"value"`
}

// Validate implements validatable; PromiseSettleData has no cross-field rules.
func (d *PromiseSettleData) Validate(*RequestHead) error { return nil }

type PromiseRegisterCallbackData struct {
	Awaiter string `json:"awaiter" validate:"required"`
	Awaited string `json:"awaited" validate:"required"`
}

// Validate rejects a callback whose awaiter and awaited are the same promise.
func (d *PromiseRegisterCallbackData) Validate(*RequestHead) error {
	if d.Awaited == d.Awaiter {
		return errors.New("awaited and awaiter must differ")
	}
	return nil
}

type PromiseRegisterListenerData struct {
	Awaited string `json:"awaited" validate:"required"`
	Address string `json:"address" validate:"required"`
}

// Validate implements validatable; PromiseRegisterListenerData has no cross-field rules.
func (d *PromiseRegisterListenerData) Validate(*RequestHead) error { return nil }

// Task request data types

type TaskGetData struct {
	ID string `json:"id" validate:"required"`
}

// Validate implements validatable; TaskGetData has no cross-field rules.
func (d *TaskGetData) Validate(*RequestHead) error { return nil }

type TaskCreateData struct {
	PID    string          `json:"pid"    validate:"required"`
	TTL    int64           `json:"ttl"    validate:"min=1"`
	Action json.RawMessage `json:"action" validate:"required"`

	action *PromiseCreateData // parsed Action, populated by Validate
}

// Validate parses and validates the nested promise.create action, storing the
// result on d for the handler. The action must carry a resonate:target tag.
func (d *TaskCreateData) Validate(head *RequestHead) error {
	var actionReq RawRequest
	if err := json.Unmarshal(d.Action, &actionReq); err != nil {
		return err
	}
	actionData, err := decode[PromiseCreateData](actionReq.Data, head)
	if err != nil {
		return err
	}
	if actionData.Tags == nil || actionData.Tags["resonate:target"] == "" {
		return errors.New("action must carry a resonate:target tag")
	}
	d.action = actionData
	return nil
}

type TaskAcquireData struct {
	ID      string `json:"id"      validate:"required"`
	Version *int   `json:"version" validate:"required,min=0"`
	PID     string `json:"pid"     validate:"required"`
	TTL     int64  `json:"ttl"     validate:"min=1"`
}

// Validate implements validatable; TaskAcquireData has no cross-field rules.
func (d *TaskAcquireData) Validate(*RequestHead) error { return nil }

type TaskReleaseData struct {
	ID      string `json:"id"      validate:"required"`
	Version *int   `json:"version" validate:"required,min=0"`
}

// Validate implements validatable; TaskReleaseData has no cross-field rules.
func (d *TaskReleaseData) Validate(*RequestHead) error { return nil }

type TaskSuspendData struct {
	ID      string            `json:"id"      validate:"required"`
	Version *int              `json:"version" validate:"required,min=0"`
	Actions []json.RawMessage `json:"actions" validate:"required,min=1"`

	actions []*PromiseRegisterCallbackData // parsed Actions, populated by Validate
}

// Validate parses and validates the nested promise.register_callback actions,
// storing the results on d for the handler. Every action must await another
// promise on behalf of the suspending task.
func (d *TaskSuspendData) Validate(head *RequestHead) error {
	d.actions = make([]*PromiseRegisterCallbackData, 0, len(d.Actions))
	for _, rawAction := range d.Actions {
		var actionReq RawRequest
		if err := json.Unmarshal(rawAction, &actionReq); err != nil {
			return err
		}
		actionData, err := decode[PromiseRegisterCallbackData](actionReq.Data, head)
		if err != nil {
			return err
		}
		if actionData.Awaiter != d.ID {
			return errors.New("action awaiter must be the suspending task")
		}
		if actionData.Awaited == d.ID {
			return errors.New("action awaited must not be the suspending task")
		}
		d.actions = append(d.actions, actionData)
	}
	return nil
}

type TaskHaltData struct {
	ID string `json:"id" validate:"required"`
}

// Validate implements validatable; TaskHaltData has no cross-field rules.
func (d *TaskHaltData) Validate(*RequestHead) error { return nil }

type TaskContinueData struct {
	ID string `json:"id" validate:"required"`
}

// Validate implements validatable; TaskContinueData has no cross-field rules.
func (d *TaskContinueData) Validate(*RequestHead) error { return nil }

type TaskFulfillData struct {
	ID      string          `json:"id"      validate:"required"`
	Version *int            `json:"version" validate:"required,min=0"`
	Action  json.RawMessage `json:"action"  validate:"required"`

	action *PromiseSettleData // parsed Action, populated by Validate
}

// Validate parses and validates the nested promise.settle action, storing the
// result on d for the handler. The action must settle the task's own promise.
func (d *TaskFulfillData) Validate(head *RequestHead) error {
	var actionReq RawRequest
	if err := json.Unmarshal(d.Action, &actionReq); err != nil {
		return err
	}
	actionData, err := decode[PromiseSettleData](actionReq.Data, head)
	if err != nil {
		return err
	}
	if actionData.ID != d.ID {
		return errors.New("action promise ID must match task ID")
	}
	d.action = actionData
	return nil
}

type TaskFenceData struct {
	ID      string          `json:"id"      validate:"required"`
	Version *int            `json:"version" validate:"required,min=0"`
	Action  json.RawMessage `json:"action"  validate:"required"`

	actionReq    *RawRequest        // parsed Action envelope, populated by Validate
	createAction *PromiseCreateData // parsed promise.create action (nil for promise.settle)
	settleAction *PromiseSettleData // parsed promise.settle action (nil for promise.create)
}

// Validate parses and validates the nested action (promise.create or
// promise.settle), storing the results on d for the handler. The nested
// validation runs against the action's own head, since a fenced action may
// target another origin. The action must not address the task's own promise.
func (d *TaskFenceData) Validate(*RequestHead) error {
	var actionReq RawRequest
	if err := json.Unmarshal(d.Action, &actionReq); err != nil {
		return err
	}
	switch actionReq.Kind {
	case "promise.create":
		actionData, err := decode[PromiseCreateData](actionReq.Data, &actionReq.Head)
		if err != nil {
			return err
		}
		if actionData.ID == d.ID {
			return errors.New("action promise ID must differ from task ID")
		}
		d.createAction = actionData
	case "promise.settle":
		actionData, err := decode[PromiseSettleData](actionReq.Data, &actionReq.Head)
		if err != nil {
			return err
		}
		if actionData.ID == d.ID {
			return errors.New("action promise ID must differ from task ID")
		}
		d.settleAction = actionData
	default:
		return errors.New("unsupported action kind")
	}
	d.actionReq = &actionReq
	return nil
}

type HeartbeatItem struct {
	ID      string `json:"id"      validate:"required"`
	Version int    `json:"version" validate:"min=0"`
}

type TaskHeartbeatData struct {
	PID   string          `json:"pid"   validate:"required"`
	Tasks []HeartbeatItem `json:"tasks" validate:"required,dive"`
}

// Validate implements validatable; TaskHeartbeatData has no cross-field rules.
func (d *TaskHeartbeatData) Validate(*RequestHead) error { return nil }

// Schedule request data types

type ScheduleGetData struct {
	ID string `json:"id" validate:"required"`
}

// Validate implements validatable; ScheduleGetData has no cross-field rules.
func (d *ScheduleGetData) Validate(*RequestHead) error { return nil }

type ScheduleCreateData struct {
	ID             string `json:"id"             validate:"required"`
	Cron           string `json:"cron"           validate:"required,cron_fields"`
	PromiseID      string `json:"promiseId"      validate:"required"`
	PromiseTimeout *int64 `json:"promiseTimeout" validate:"required,min=0"`
	PromiseParam   Value  `json:"promiseParam"`
	PromiseTags    Tags   `json:"promiseTags"`
}

// Validate implements validatable; ScheduleCreateData has no cross-field rules.
func (d *ScheduleCreateData) Validate(*RequestHead) error { return nil }

type ScheduleDeleteData struct {
	ID string `json:"id" validate:"required"`
}

// Validate implements validatable; ScheduleDeleteData has no cross-field rules.
func (d *ScheduleDeleteData) Validate(*RequestHead) error { return nil }

// Debug types

type DebugTickData struct {
	Time int64 `json:"time" validate:"min=0"`
}

// Validate rejects a tick whose time disagrees with the head's debug time.
func (d *DebugTickData) Validate(head *RequestHead) error {
	if head.DebugTime != nil && d.Time != *head.DebugTime {
		return errors.New("time must match head debug time")
	}
	return nil
}

type DebugTickAction struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

type ExecuteMsgTaskRef struct {
	ID      string `json:"id"`
	Version int    `json:"version"`
}

type ExecuteMsgData struct {
	Task ExecuteMsgTaskRef `json:"task"`
}

type ExecuteMsgHead struct {
	ServerURL string `json:"serverUrl,omitempty"`
}

type ExecuteMsg struct {
	Kind string         `json:"kind"`
	Head ExecuteMsgHead `json:"head"`
	Data ExecuteMsgData `json:"data"`
}

type UnblockMsgData struct {
	Promise *Promise `json:"promise"`
}

type UnblockMsgHead struct {
	ServerURL string `json:"serverUrl,omitempty"`
}

type UnblockMsg struct {
	Kind string         `json:"kind"`
	Head UnblockMsgHead `json:"head"`
	Data UnblockMsgData `json:"data"`
}

type OutgoingMessage struct {
	Key     string            `json:"key,omitempty"`
	Address string            `json:"address"`
	Headers map[string]string `json:"headers,omitempty"`
	Message json.RawMessage   `json:"message"`
	Confirm bool              `json:"confirm,omitempty"`
}

type OutgoingTimeout struct {
	Op         string            `json:"op"`
	Subject    string            `json:"subject"`
	ScheduleAt string            `json:"scheduleAt,omitempty"`
	Target     string            `json:"target,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Message    json.RawMessage   `json:"message,omitempty"`
}

// ---- timeout request data types ----

type PromiseTimeoutData struct {
	ID        string `json:"id"`
	TimeoutAt int64  `json:"timeoutAt"`
}

type TaskTimeoutData struct {
	ID        string `json:"id"`
	Version   int    `json:"version"`
	Type      int    `json:"type"`
	TimeoutAt int64  `json:"timeoutAt"`
}

type ScheduleTimeoutData struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

const (
	TaskTimeoutTypeRetry = 0 // pending task, retry execute
	TaskTimeoutTypeLease = 1 // acquired task, lease expiry

	TaskRetryTTL = 30_000 // ms before a pending task is re-executed
)

// Response serializes a response message with the given kind, correlation ID, status, and data.
func Response(kind, corrID string, status int, data any) []byte {
	b, _ := json.Marshal(struct {
		Kind string       `json:"kind"`
		Head ResponseHead `json:"head"`
		Data any          `json:"data"`
	}{
		Kind: kind,
		Head: ResponseHead{CorrID: corrID, Status: status, Version: Version},
		Data: data,
	})
	return b
}
