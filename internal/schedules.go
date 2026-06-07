package internal

import (
	"bytes"
	"fmt"
	"strings"
	"text/template"
	"time"

	"github.com/robfig/cron/v3"
)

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
	}
	state.Schedules[data.ID] = ss
	return Response("schedule.create", head.CorrID, 200, scheduleData{Schedule: ss.toSchedule()})
}

// handleScheduleDelete removes a schedule by ID.
func handleScheduleDelete(state *OriginState, head *RequestHead, data *ScheduleDeleteData, _ int64) []byte {
	if _, ok := state.Schedules[data.ID]; !ok {
		return Response("schedule.delete", head.CorrID, 404, "not found")
	}
	delete(state.Schedules, data.ID)
	return Response("schedule.delete", head.CorrID, 200, struct{}{})
}
