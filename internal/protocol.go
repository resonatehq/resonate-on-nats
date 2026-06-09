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
	Auth      string `json:"auth,omitempty"`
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

type PromiseCreateData struct {
	ID        string `json:"id"        validate:"required,no_null_bytes"`
	TimeoutAt *int64 `json:"timeoutAt" validate:"required,min=0"`
	Param     Value  `json:"param"`
	Tags      Tags   `json:"tags"`
}

type PromiseSettleData struct {
	ID    string `json:"id"    validate:"required"`
	State string `json:"state" validate:"required,oneof=resolved rejected rejected_canceled"`
	Value Value  `json:"value"`
}

type PromiseRegisterCallbackData struct {
	Awaiter string `json:"awaiter" validate:"required"`
	Awaited string `json:"awaited" validate:"required"`
}

type PromiseRegisterListenerData struct {
	Awaited string `json:"awaited" validate:"required"`
	Address string `json:"address" validate:"required"`
}

// Task request data types

type TaskGetData struct {
	ID string `json:"id" validate:"required"`
}

type TaskCreateData struct {
	PID    string          `json:"pid"    validate:"required"`
	TTL    int64           `json:"ttl"    validate:"min=1"`
	Action json.RawMessage `json:"action" validate:"required"`
}

type TaskAcquireData struct {
	ID      string `json:"id"      validate:"required"`
	Version *int   `json:"version" validate:"required,min=0"`
	PID     string `json:"pid"     validate:"required"`
	TTL     int64  `json:"ttl"     validate:"min=1"`
}

type TaskReleaseData struct {
	ID      string `json:"id"      validate:"required"`
	Version *int   `json:"version" validate:"required,min=0"`
}

type TaskSuspendData struct {
	ID      string            `json:"id"      validate:"required"`
	Version *int              `json:"version" validate:"required,min=0"`
	Actions []json.RawMessage `json:"actions" validate:"required,min=1"`
}

type TaskHaltData struct {
	ID string `json:"id" validate:"required"`
}

type TaskContinueData struct {
	ID string `json:"id" validate:"required"`
}

type TaskFulfillData struct {
	ID      string          `json:"id"      validate:"required"`
	Version *int            `json:"version" validate:"required,min=0"`
	Action  json.RawMessage `json:"action"  validate:"required"`
}

type TaskFenceData struct {
	ID      string          `json:"id"      validate:"required"`
	Version *int            `json:"version" validate:"required,min=0"`
	Action  json.RawMessage `json:"action"  validate:"required"`
}

type HeartbeatItem struct {
	ID      string `json:"id"      validate:"required"`
	Version int    `json:"version" validate:"min=0"`
}

type TaskHeartbeatData struct {
	PID   string          `json:"pid"   validate:"required"`
	Tasks []HeartbeatItem `json:"tasks" validate:"required,dive"`
}

// Schedule request data types

type ScheduleGetData struct {
	ID string `json:"id" validate:"required"`
}

type ScheduleCreateData struct {
	ID             string `json:"id"             validate:"required"`
	Cron           string `json:"cron"           validate:"required,cron_fields"`
	PromiseID      string `json:"promiseId"      validate:"required"`
	PromiseTimeout *int64 `json:"promiseTimeout" validate:"required,min=0"`
	PromiseParam   Value  `json:"promiseParam"`
	PromiseTags    Tags   `json:"promiseTags"`
}

type ScheduleDeleteData struct {
	ID string `json:"id" validate:"required"`
}

// Debug types

type DebugTickData struct {
	Time int64 `json:"time" validate:"min=0"`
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
