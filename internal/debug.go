package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ---- snap response types ----

type promiseSnap struct {
	Promise
	Origin string `json:"origin"`
}

type promiseTimeoutSnap struct {
	ID      string `json:"id"`
	Timeout int64  `json:"timeout"`
	Origin  string `json:"origin"`
}

type callbackSnap struct {
	Awaited string `json:"awaited"`
	Awaiter string `json:"awaiter"`
	Origin  string `json:"origin"`
}

type listenerSnap struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Origin  string `json:"origin"`
}

type taskSnap struct {
	Task
	Origin string `json:"origin"`
}

type taskTimeoutSnap struct {
	ID      string `json:"id"`
	Type    int    `json:"type"`
	Timeout int64  `json:"timeout"`
	Origin  string `json:"origin"`
}

type scheduleSnap struct {
	Schedule
	Origin string `json:"origin"`
}

type scheduleTimeoutSnap struct {
	ID      string `json:"id"`
	Timeout int64  `json:"timeout"`
	Origin  string `json:"origin"`
}

type messageSnap struct {
	Address string          `json:"address"`
	Message json.RawMessage `json:"message"`
}

type debugSnapData struct {
	Promises         []promiseSnap         `json:"promises"`
	PromiseTimeouts  []promiseTimeoutSnap  `json:"promiseTimeouts"`
	Callbacks        []callbackSnap        `json:"callbacks"`
	Listeners        []listenerSnap        `json:"listeners"`
	Tasks            []taskSnap            `json:"tasks"`
	TaskTimeouts     []taskTimeoutSnap     `json:"taskTimeouts"`
	Schedules        []scheduleSnap        `json:"schedules"`
	ScheduleTimeouts []scheduleTimeoutSnap `json:"scheduleTimeouts"`
	Messages         []messageSnap         `json:"messages"`
}

// ---- handlers ----

func handleDebugStart(kv jetstream.KeyValue, head *RequestHead) []byte {
	if _, err := kv.Put(context.Background(), DebugKey, []byte("1")); err != nil {
		return Response("debug.start", head.CorrID, 500, fmt.Sprintf("kv put: %s", err))
	}
	return Response("debug.start", head.CorrID, 200, struct{}{})
}

func handleDebugStop(kv jetstream.KeyValue, head *RequestHead) []byte {
	err := kv.Delete(context.Background(), DebugKey)
	if err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return Response("debug.stop", head.CorrID, 500, fmt.Sprintf("kv delete: %s", err))
	}
	return Response("debug.stop", head.CorrID, 200, struct{}{})
}

func handleDebugReset(js jetstream.JetStream, kv jetstream.KeyValue, head *RequestHead) []byte {
	ctx := context.Background()
	// Purge the stream first so no queued loop-back request or scheduled timeout
	// published before the key sweep can re-create state after it. The KV bucket is
	// backed by its own stream, so the per-key purge below is still required.
	stream, err := js.Stream(ctx, StreamName)
	if err != nil {
		return Response("debug.reset", head.CorrID, 500, fmt.Sprintf("purge stream: %s", err))
	}
	if err := stream.Purge(ctx); err != nil {
		return Response("debug.reset", head.CorrID, 500, fmt.Sprintf("purge stream: %s", err))
	}
	keys, err := kv.Keys(ctx)
	if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
		return Response("debug.reset", head.CorrID, 500, fmt.Sprintf("kv keys: %s", err))
	}
	for _, key := range keys {
		if key == DebugKey {
			continue
		}
		if err := kv.Purge(ctx, key); err != nil {
			return Response("debug.reset", head.CorrID, 500, fmt.Sprintf("kv purge %s: %s", key, err))
		}
	}
	return Response("debug.reset", head.CorrID, 200, struct{}{})
}

func handleDebugTick(kv jetstream.KeyValue, head *RequestHead, data *DebugTickData) []byte {
	keys, err := kv.Keys(context.Background())
	if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
		return Response("debug.tick", head.CorrID, 500, fmt.Sprintf("kv keys: %s", err))
	}

	for _, key := range keys {
		if key == DebugKey {
			continue
		}
		if err := tickOrigin(kv, key, data.Time); err != nil {
			return Response("debug.tick", head.CorrID, 500, fmt.Sprintf("tick %s: %s", key, err))
		}
	}

	// Actions are vestigial — the protocol still types them but callers no longer consume them.
	return Response("debug.tick", head.CorrID, 200, []DebugTickAction{})
}

// tickOrigin advances a single origin's state to time t: it dispatches due promise,
// task, and schedule timeouts, applies confirmed outgoing messages to their target
// origins, and persists the result with a CAS write, retrying the whole pass on a
// lost race. Timeout dispatches are fenced and message applies go through Dispatch,
// so re-running the pass against freshly loaded state is safe.
func tickOrigin(kv jetstream.KeyValue, key string, t int64) error {
	ctx := context.Background()
	const maxRetries = 5
	for range maxRetries {
		entry, err := kv.Get(ctx, key)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil // deleted between Keys and Get
		}
		if err != nil {
			return fmt.Errorf("kv get: %w", err)
		}

		var state OriginState
		if err := json.Unmarshal(entry.Value(), &state); err != nil {
			return fmt.Errorf("unmarshal: %w", err)
		}
		initOriginState(&state)

		// Promise timeouts: one Dispatch call suffices — applyTimeouts (called at the
		// top of every Dispatch invocation) expires all pending promises with
		// TimeoutAt <= t in a single sweep.
		for _, sp := range state.Promises {
			if sp.IsPending() && sp.TimeoutAt <= t {
				reqData, _ := json.Marshal(PromiseTimeoutData{ID: sp.ID, TimeoutAt: sp.TimeoutAt})
				req := &RawRequest{
					Kind: "promise.timeout",
					Head: RequestHead{CorrID: newCorrID(), Version: Version, Origin: state.Origin},
					Data: reqData,
				}
				Dispatch(&state, req, nil, nil, kv, t, true)
				break
			}
		}

		// Task timeouts: synthesize a task.timeout request from each task whose
		// TimeoutAt <= t. Type is derived from task.State; handleTaskTimeout's fence
		// checks (version + timeoutAt) ensure stale dispatches are no-ops.
		for _, task := range state.Tasks {
			if task.TimeoutAt == nil || *task.TimeoutAt > t {
				continue
			}
			var timeoutType int
			switch task.State {
			case "pending":
				timeoutType = TaskTimeoutTypeRetry
			case "acquired":
				timeoutType = TaskTimeoutTypeLease
			default:
				continue
			}
			reqData, _ := json.Marshal(TaskTimeoutData{
				ID:        task.ID,
				Version:   task.Version,
				Type:      timeoutType,
				TimeoutAt: *task.TimeoutAt,
			})
			req := &RawRequest{
				Kind: "task.timeout",
				Head: RequestHead{CorrID: newCorrID(), Version: Version, Origin: state.Origin},
				Data: reqData,
			}
			Dispatch(&state, req, nil, nil, kv, t, true)
		}

		// Schedule timeouts: compute scheduleNext the same way NATS would, inject it as
		// a header, and route through the normal schedule.timeout Dispatch path.
		// Loop for catch-up: one Dispatch call per missed cron slot.
		for _, ss := range state.Schedules {
			sched, err := parseCron(ss.Cron)
			if err != nil {
				continue
			}
			for ss.NextRunAt <= t {
				next := sched.Next(time.UnixMilli(ss.NextRunAt))

				reqData, _ := json.Marshal(ScheduleTimeoutData{ID: ss.ID, Token: ss.Token})
				req := &RawRequest{
					Kind: "schedule.timeout",
					Head: RequestHead{CorrID: newCorrID(), Version: Version, Origin: state.Origin},
					Data: reqData,
				}
				headers := nats.Header{}
				headers.Set("Nats-Schedule-Next", next.UTC().Format(time.RFC3339))

				Dispatch(&state, req, headers, nil, kv, t, true)
			}
		}

		// Flush confirmed-publish outgoing messages to their target origin partitions.
		// In the real system publishMessages + processMessage handles this over NATS;
		// here we apply them synchronously via applyToOriginKV.
		// Non-confirmed messages (task execute, unblock, etc.) are left intact.
		remaining := state.Messages[:0]
		for _, msg := range state.Messages {
			if !msg.Confirm {
				remaining = append(remaining, msg)
				continue
			}
			var req RawRequest
			if err := json.Unmarshal(msg.Message, &req); err != nil {
				remaining = append(remaining, msg)
				continue
			}
			if err := applyToOriginKV(kv, req, t); err != nil {
				return fmt.Errorf("apply message to %q: %w", req.Head.Origin, err)
			}
		}
		state.Messages = remaining

		_, err = SaveState(kv, make(map[string]*cacheEntry), state.Origin, &state, entry.Revision())
		if errors.Is(err, ErrCASConflict) {
			continue
		}
		return err
	}
	return ErrCASConflict
}

// applyToOriginKV loads the origin named in req.Head.Origin, dispatches req against it,
// and persists the result with a CAS write, retrying on a lost race. Used by tickOrigin
// to apply schedule-fired promise.create messages synchronously without going through NATS.
func applyToOriginKV(kv jetstream.KeyValue, req RawRequest, now int64) error {
	origin := req.Head.Origin
	if origin == "" {
		return errors.New("message has no origin")
	}
	if req.Head.DebugTime != nil {
		now = *req.Head.DebugTime
	}
	const maxRetries = 5
	for range maxRetries {
		cache := make(map[string]*cacheEntry)
		state, revision, err := LoadState(kv, cache, origin)
		if err != nil {
			return err
		}
		Dispatch(state, &req, nil, nil, kv, now, true)
		_, err = SaveState(kv, cache, origin, state, revision)
		if errors.Is(err, ErrCASConflict) {
			continue
		}
		return err
	}
	return ErrCASConflict
}

func handleDebugSnap(kv jetstream.KeyValue, head *RequestHead) []byte {
	ctx := context.Background()
	keys, err := kv.Keys(ctx)
	if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
		return Response("debug.snap", head.CorrID, 500, fmt.Sprintf("kv keys: %s", err))
	}

	snap := debugSnapData{
		Promises:         []promiseSnap{},
		PromiseTimeouts:  []promiseTimeoutSnap{},
		Callbacks:        []callbackSnap{},
		Listeners:        []listenerSnap{},
		Tasks:            []taskSnap{},
		TaskTimeouts:     []taskTimeoutSnap{},
		Schedules:        []scheduleSnap{},
		ScheduleTimeouts: []scheduleTimeoutSnap{},
		Messages:         []messageSnap{},
	}

	for _, key := range keys {
		if key == DebugKey {
			continue
		}

		entry, err := kv.Get(ctx, key)
		if err != nil {
			continue
		}

		var state OriginState
		if err := json.Unmarshal(entry.Value(), &state); err != nil {
			continue
		}
		initOriginState(&state)
		origin := state.Origin

		for _, sp := range state.Promises {
			snap.Promises = append(snap.Promises, promiseSnap{Promise: *sp.toPromise(), Origin: origin})
		}

		for awaited, awaiters := range state.Callbacks {
			for _, awaiter := range awaiters {
				snap.Callbacks = append(snap.Callbacks, callbackSnap{
					Awaited: awaited,
					Awaiter: awaiter,
					Origin:  origin,
				})
			}
		}

		for promiseID, addrs := range state.Listeners {
			for _, addr := range addrs {
				snap.Listeners = append(snap.Listeners, listenerSnap{
					ID:      promiseID,
					Address: addr,
					Origin:  origin,
				})
			}
		}

		for _, st := range state.Tasks {
			snap.Tasks = append(snap.Tasks, taskSnap{Task: *st.toTask(), Origin: origin})
		}

		for _, ss := range state.Schedules {
			snap.Schedules = append(snap.Schedules, scheduleSnap{Schedule: *ss.toSchedule(), Origin: origin})
		}

		for _, to := range state.Timeouts {
			if to.Op != "publish" {
				continue
			}
			switch {
			case strings.HasPrefix(to.Subject, "resonate.timeouts.promise."):
				var wrapper struct {
					Data PromiseTimeoutData `json:"data"`
				}
				if err := json.Unmarshal(to.Message, &wrapper); err != nil {
					continue
				}
				snap.PromiseTimeouts = append(snap.PromiseTimeouts, promiseTimeoutSnap{
					ID:      wrapper.Data.ID,
					Timeout: wrapper.Data.TimeoutAt,
					Origin:  origin,
				})
			case strings.HasPrefix(to.Subject, "resonate.timeouts.task."):
				var wrapper struct {
					Data TaskTimeoutData `json:"data"`
				}
				if err := json.Unmarshal(to.Message, &wrapper); err != nil {
					continue
				}
				snap.TaskTimeouts = append(snap.TaskTimeouts, taskTimeoutSnap{
					ID:      wrapper.Data.ID,
					Type:    wrapper.Data.Type,
					Timeout: wrapper.Data.TimeoutAt,
					Origin:  origin,
				})
			case strings.HasPrefix(to.Subject, "resonate.timeouts.schedule."):
				var wrapper struct {
					Data ScheduleTimeoutData `json:"data"`
				}
				if err := json.Unmarshal(to.Message, &wrapper); err != nil {
					continue
				}
				ss, ok := state.Schedules[wrapper.Data.ID]
				if !ok {
					continue
				}
				snap.ScheduleTimeouts = append(snap.ScheduleTimeouts, scheduleTimeoutSnap{
					ID:      wrapper.Data.ID,
					Timeout: ss.NextRunAt,
					Origin:  origin,
				})
			}
		}

		for _, msg := range state.Messages {
			snap.Messages = append(snap.Messages, messageSnap{
				Address: msg.Address,
				Message: msg.Message,
			})
		}
	}

	return Response("debug.snap", head.CorrID, 200, snap)
}

// initOriginState ensures all maps/slices in a loaded state are non-nil.
func initOriginState(s *OriginState) {
	if s.Promises == nil {
		s.Promises = make(map[string]*storedPromise)
	}
	if s.Tasks == nil {
		s.Tasks = make(map[string]*storedTask)
	}
	if s.Schedules == nil {
		s.Schedules = make(map[string]*storedSchedule)
	}
	if s.Callbacks == nil {
		s.Callbacks = make(map[string][]string)
	}
	if s.Listeners == nil {
		s.Listeners = make(map[string][]string)
	}
	if s.Messages == nil {
		s.Messages = []OutgoingMessage{}
	}
	if s.Timeouts == nil {
		s.Timeouts = []OutgoingTimeout{}
	}
}
