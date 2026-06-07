package internal

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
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

func handleDebugStart(kv nats.KeyValue, head *RequestHead) []byte {
	if _, err := kv.Put(DebugOrigin, []byte("1")); err != nil {
		return Response("debug.start", head.CorrID, 500, fmt.Sprintf("kv put: %s", err))
	}
	return Response("debug.start", head.CorrID, 200, struct{}{})
}

func handleDebugStop(kv nats.KeyValue, head *RequestHead) []byte {
	err := kv.Delete(DebugOrigin)
	if err != nil && !errors.Is(err, nats.ErrKeyNotFound) {
		return Response("debug.stop", head.CorrID, 500, fmt.Sprintf("kv delete: %s", err))
	}
	return Response("debug.stop", head.CorrID, 200, struct{}{})
}

func handleDebugReset(kv nats.KeyValue, head *RequestHead) []byte {
	keys, err := kv.Keys()
	if err != nil && !errors.Is(err, nats.ErrNoKeysFound) {
		return Response("debug.reset", head.CorrID, 500, fmt.Sprintf("kv keys: %s", err))
	}
	for _, key := range keys {
		if err := kv.Delete(key); err != nil {
			return Response("debug.reset", head.CorrID, 500, fmt.Sprintf("kv delete %s: %s", key, err))
		}
	}
	return Response("debug.reset", head.CorrID, 200, struct{}{})
}

func handleDebugTick(kv nats.KeyValue, head *RequestHead, data *DebugTickData) []byte {
	keys, err := kv.Keys()
	if err != nil && !errors.Is(err, nats.ErrNoKeysFound) {
		return Response("debug.tick", head.CorrID, 500, fmt.Sprintf("kv keys: %s", err))
	}

	t := data.Time

	for _, key := range keys {
		if key == DebugOrigin {
			continue
		}

		entry, err := kv.Get(key)
		if err != nil {
			continue
		}

		var state OriginState
		if err := json.Unmarshal(entry.Value(), &state); err != nil {
			continue
		}
		initOriginState(&state)

		changed := false

		// Apply promise timeouts: expire pending promises whose timeoutAt <= t.
		for _, p := range state.Promises {
			if !p.IsPending() || t < p.TimeoutAt {
				continue
			}
			newState := "rejected_timedout"
			if p.IsTimer() {
				newState = "resolved"
			}
			settlePromise(&state, p, newState, Value{}, p.TimeoutAt)
			changed = true
		}

		// Collect lease timeouts to process (avoid mutating map during range).
		type leaseExpiry struct {
			taskID string
			expiry int64
		}
		var expiredLeases []leaseExpiry
		for taskID, expiry := range state.Leases {
			if expiry <= t {
				expiredLeases = append(expiredLeases, leaseExpiry{taskID, expiry})
			}
		}

		// Apply lease timeouts: release acquired tasks whose lease has expired.
		for _, le := range expiredLeases {
			task, ok := state.Tasks[le.taskID]
			if !ok || task.State != "acquired" {
				delete(state.Leases, le.taskID)
				changed = true
				continue
			}
			task.State = "pending"
			task.TTL = nil
			task.PID = nil
			delete(state.Leases, le.taskID)
			state.RetryTimeouts[le.taskID] = t + TaskRetryTTL
			appendExecuteMsg(&state, task)
			changed = true
		}

		// Collect retry timeouts to process.
		type retryExpiry struct {
			taskID string
			expiry int64
		}
		var expiredRetries []retryExpiry
		for taskID, expiry := range state.RetryTimeouts {
			if expiry <= t {
				expiredRetries = append(expiredRetries, retryExpiry{taskID, expiry})
			}
		}

		// Apply retry timeouts: re-send execute for pending tasks whose retry timeout expired.
		for _, re := range expiredRetries {
			task, ok := state.Tasks[re.taskID]
			if !ok || task.State != "pending" {
				delete(state.RetryTimeouts, re.taskID)
				changed = true
				continue
			}
			state.RetryTimeouts[re.taskID] = t + TaskRetryTTL
			appendExecuteMsg(&state, task)
			changed = true
		}

		// Fire scheduled runs whose NextRunAt <= t.
		for _, s := range state.Schedules {
			if s.NextRunAt > t {
				continue
			}
			sched, err := parseCron(s.Cron)
			if err != nil {
				continue
			}
			for s.NextRunAt <= t {
				firedAt := s.NextRunAt
				promiseID := evalPromiseID(s.PromiseID, s.ID, firedAt)
				tags := make(map[string]string, len(s.PromiseTags)+5)
				for k, v := range s.PromiseTags {
					tags[k] = v
				}
				tags["resonate:origin"] = promiseID
				tags["resonate:branch"] = promiseID
				tags["resonate:parent"] = promiseID
				tags["resonate:prefix"] = promiseID
				tags["resonate:schedule"] = s.ID
				timeout := firedAt + s.PromiseTimeout
				pd := &PromiseCreateData{
					ID:        promiseID,
					Param:     s.PromiseParam,
					Tags:      tags,
					TimeoutAt: &timeout,
				}

				// Store the promise in its own origin partition (keyed by promiseID),
				// not in the schedule's partition.
				var pState OriginState
				var pRevision uint64
				pEntry, pErr := kv.Get(kvKey(promiseID))
				if errors.Is(pErr, nats.ErrKeyNotFound) {
					pState = *newOriginState()
				} else if pErr == nil {
					if err := json.Unmarshal(pEntry.Value(), &pState); err == nil {
						initOriginState(&pState)
						pRevision = pEntry.Revision()
					} else {
						pState = *newOriginState()
					}
				}
				applyPromiseCreate(&pState, pd, firedAt, t)
				if pData, err := json.Marshal(&pState); err == nil {
					if pRevision == 0 {
						kv.Create(kvKey(promiseID), pData) //nolint
					} else {
						kv.Update(kvKey(promiseID), pData, pRevision) //nolint
					}
				}

				lastFiredAt := firedAt
				s.LastRunAt = &lastFiredAt
				s.NextRunAt = sched.Next(time.UnixMilli(firedAt)).UnixMilli()
				changed = true
			}
		}

		if !changed {
			continue
		}

		newData, err := json.Marshal(&state)
		if err != nil {
			return Response("debug.tick", head.CorrID, 500, fmt.Sprintf("marshal %s: %s", key, err))
		}
		// Best-effort CAS write; skip on conflict (debug ops are test-context only).
		kv.Update(key, newData, entry.Revision()) //nolint
	}

	// Actions are vestigial — the protocol still types them but callers no longer consume them.
	return Response("debug.tick", head.CorrID, 200, []DebugTickAction{})
}

func handleDebugSnap(kv nats.KeyValue, head *RequestHead) []byte {
	keys, err := kv.Keys()
	if err != nil && !errors.Is(err, nats.ErrNoKeysFound) {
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
		if key == DebugOrigin {
			continue
		}

		entry, err := kv.Get(key)
		if err != nil {
			continue
		}

		var state OriginState
		if err := json.Unmarshal(entry.Value(), &state); err != nil {
			continue
		}
		initOriginState(&state)
		origin := kvDecodeKey(key)

		for _, p := range state.Promises {
			snap.Promises = append(snap.Promises, promiseSnap{Promise: *p, Origin: origin})
			if p.IsPending() {
				snap.PromiseTimeouts = append(snap.PromiseTimeouts, promiseTimeoutSnap{
					ID:      p.ID,
					Timeout: p.TimeoutAt,
					Origin:  origin,
				})
			}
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

		for _, task := range state.Tasks {
			snap.Tasks = append(snap.Tasks, taskSnap{Task: *task, Origin: origin})
		}

		for taskID, expiry := range state.Leases {
			snap.TaskTimeouts = append(snap.TaskTimeouts, taskTimeoutSnap{
				ID:      taskID,
				Type:    TaskTimeoutTypeLease,
				Timeout: expiry,
				Origin:  origin,
			})
		}

		for taskID, expiry := range state.RetryTimeouts {
			snap.TaskTimeouts = append(snap.TaskTimeouts, taskTimeoutSnap{
				ID:      taskID,
				Type:    TaskTimeoutTypeRetry,
				Timeout: expiry,
				Origin:  origin,
			})
		}

		for _, s := range state.Schedules {
			snap.Schedules = append(snap.Schedules, scheduleSnap{Schedule: *s, Origin: origin})
			snap.ScheduleTimeouts = append(snap.ScheduleTimeouts, scheduleTimeoutSnap{
				ID:      s.ID,
				Timeout: s.NextRunAt,
				Origin:  origin,
			})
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
		s.Promises = make(map[string]*Promise)
	}
	if s.Tasks == nil {
		s.Tasks = make(map[string]*Task)
	}
	if s.Schedules == nil {
		s.Schedules = make(map[string]*Schedule)
	}
	if s.Callbacks == nil {
		s.Callbacks = make(map[string][]string)
	}
	if s.Listeners == nil {
		s.Listeners = make(map[string][]string)
	}
	if s.Leases == nil {
		s.Leases = make(map[string]int64)
	}
	if s.RetryTimeouts == nil {
		s.RetryTimeouts = make(map[string]int64)
	}
	if s.Messages == nil {
		s.Messages = []OutgoingMessage{}
	}
}
