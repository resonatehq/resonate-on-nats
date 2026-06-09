package internal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"text/template"
	"time"

	"github.com/robfig/cron/v3"
)

// natsCron converts a 5-field standard cron expression to the 6-field form
// required by the NATS server scheduler (which uses seconds as the first field).
// 6-field expressions are passed through unchanged.
func natsCron(expr string) string {
	if len(strings.Fields(expr)) == 5 {
		return "0 " + expr
	}
	return expr
}

type scheduleData struct {
	Schedule *Schedule `json:"schedule"`
}

// parseCron parses a 5-field (standard) or 6-field (with seconds) cron expression.
func parseCron(spec string) (cron.Schedule, error) {
	fields := strings.Fields(spec)
	switch len(fields) {
	case 5:
		return cron.ParseStandard(spec)
	case 6:
		p := cron.NewParser(cron.Second | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
		return p.Parse(spec)
	default:
		return nil, fmt.Errorf("invalid cron expression: expected 5 or 6 fields, got %d", len(fields))
	}
}

// evalPromiseID substitutes {{.id}} and {{.timestamp}} in the template string.
func evalPromiseID(tmpl string, scheduleID string, timestamp int64) string {
	t, err := template.New("").Parse(tmpl)
	if err != nil {
		return tmpl
	}
	data := map[string]interface{}{
		"id":        scheduleID,
		"timestamp": timestamp,
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, data); err != nil {
		return tmpl
	}
	return buf.String()
}

// appendScheduleTimeout registers a JetStream cron schedule for the schedule's cron expression.
func appendScheduleTimeout(state *OriginState, ss *storedSchedule) {
	subject := scheduleTimeoutSubject(ss.ID)
	target := PublishSubject(state.Origin)

	type scheduleTimeoutMsg struct {
		Kind string              `json:"kind"`
		Head RequestHead         `json:"head"`
		Data ScheduleTimeoutData `json:"data"`
	}
	msg := scheduleTimeoutMsg{
		Kind: "schedule.timeout",
		Head: RequestHead{CorrID: newCorrID(), Version: Version, Origin: state.Origin},
		Data: ScheduleTimeoutData{ID: ss.ID, Token: ss.Token},
	}
	b, _ := json.Marshal(msg)

	upsertTimeout(state, OutgoingTimeout{
		Op:         "publish",
		Subject:    subject,
		ScheduleAt: natsCron(ss.Cron),
		Target:     target,
		Headers:    map[string]string{"Resonate-Reply-To": "resonate.internal.noreply"},
		Message:    b,
	})
}

// purgeScheduleTimeout cancels any pending schedule cron registration.
func purgeScheduleTimeout(state *OriginState, scheduleID string) {
	upsertTimeout(state, OutgoingTimeout{
		Op:      "purge",
		Subject: scheduleTimeoutSubject(scheduleID),
	})
}

// handleScheduleGet implements schedule get.
func handleScheduleGet(state *OriginState, head *RequestHead, data *ScheduleGetData, _ int64) []byte {
	ss, ok := state.Schedules[data.ID]
	if !ok {
		return Response("schedule.get", head.CorrID, 404, "not found")
	}
	return Response("schedule.get", head.CorrID, 200, scheduleData{Schedule: ss.toSchedule()})
}

// handleScheduleCreate stores a new schedule (idempotent by ID).
func handleScheduleCreate(state *OriginState, head *RequestHead, data *ScheduleCreateData, now int64) []byte {
	if existing, ok := state.Schedules[data.ID]; ok {
		return Response("schedule.create", head.CorrID, 200, scheduleData{Schedule: existing.toSchedule()})
	}
	sched, err := parseCron(data.Cron)
	if err != nil {
		return Response("schedule.create", head.CorrID, 400, "invalid cron expression")
	}
	ss := &storedSchedule{
		ID:             data.ID,
		Cron:           data.Cron,
		PromiseID:      data.PromiseID,
		PromiseTimeout: *data.PromiseTimeout,
		PromiseParam:   data.PromiseParam,
		PromiseTags:    data.PromiseTags,
		CreatedAt:      now,
		NextRunAt:      sched.Next(time.UnixMilli(now)).UnixMilli(),
		Token:          newCorrID(),
	}
	state.Schedules[data.ID] = ss
	appendScheduleTimeout(state, ss)
	return Response("schedule.create", head.CorrID, 200, scheduleData{Schedule: ss.toSchedule()})
}

// handleScheduleDelete removes a schedule by ID.
func handleScheduleDelete(state *OriginState, head *RequestHead, data *ScheduleDeleteData, _ int64) []byte {
	if _, ok := state.Schedules[data.ID]; !ok {
		return Response("schedule.delete", head.CorrID, 404, "not found")
	}
	delete(state.Schedules, data.ID)
	purgeScheduleTimeout(state, data.ID)
	return Response("schedule.delete", head.CorrID, 200, struct{}{})
}

// handleScheduleTimeout handles a cron-fired schedule.timeout message from the JetStream scheduler.
// The handler creates the schedule-fired promise by appending a promise.create outgoing message.
func handleScheduleTimeout(state *OriginState, head *RequestHead, data *ScheduleTimeoutData, scheduleNext string, now int64) []byte {
	ss, ok := state.Schedules[data.ID]
	if !ok {
		return nil
	}
	if ss.Token != data.Token {
		return nil
	}
	if scheduleNext == "" {
		return nil
	}
	nextRunAt, err := time.Parse(time.RFC3339, scheduleNext)
	if err != nil {
		slog.Error("handleScheduleTimeout: parse Nats-Schedule-Next", "err", err)
		return nil
	}
	nextRunAtMs := nextRunAt.UnixMilli()
	if ss.NextRunAt == nextRunAtMs {
		return nil // redelivery; already processed
	}

	firedAt := ss.NextRunAt
	promiseID := evalPromiseID(ss.PromiseID, ss.ID, firedAt)
	timeoutAt := firedAt + ss.PromiseTimeout

	lastFiredAt := firedAt
	ss.LastRunAt = &lastFiredAt
	ss.NextRunAt = nextRunAtMs

	// Build tags for the schedule-fired promise.
	tags := make(map[string]string, len(ss.PromiseTags)+5)
	for k, v := range ss.PromiseTags {
		tags[k] = v
	}
	tags["resonate:origin"] = promiseID
	tags["resonate:branch"] = promiseID
	tags["resonate:parent"] = promiseID
	tags["resonate:prefix"] = promiseID
	tags["resonate:schedule"] = ss.ID

	// Build a promise.create request targeting the promise's origin partition.
	reqData := PromiseCreateData{
		ID:        promiseID,
		TimeoutAt: &timeoutAt,
		Param:     ss.PromiseParam,
		Tags:      tags,
	}
	reqDataJSON, _ := json.Marshal(reqData)

	req := RawRequest{
		Kind: "promise.create",
		Head: RequestHead{
			CorrID:  newCorrID(),
			Version: Version,
			Origin:  promiseID,
			// Back-date the promise.create to the scheduled fire time. The receiving
			// partition uses DebugTime as its "now", so the promise's createdAt and
			// expiry (firedAt + PromiseTimeout) are anchored to when the schedule
			// fired, not when this outbox message happens to be delivered. That keeps
			// the transition deterministic across delivery latency and at-least-once
			// redelivery, and carries virtual time correctly in debug mode.
			DebugTime: &firedAt,
		},
		Data: reqDataJSON,
	}
	reqJSON, _ := json.Marshal(req)

	addr := PublishAddress(promiseID)
	state.Messages = append(state.Messages, OutgoingMessage{
		Key:     fmt.Sprintf("schedule.timeout:%s:%d", ss.ID, firedAt),
		Address: addr,
		Headers: map[string]string{"Resonate-Reply-To": "resonate.internal.noreply"},
		Message: reqJSON,
		Confirm: true,
	})
	return nil
}
