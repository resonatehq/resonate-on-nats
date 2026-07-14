package internal

import (
	"encoding/json"
	"strings"
	"time"
)

type promiseData struct {
	Promise *Promise `json:"promise,omitempty"`
}

// applyTimeouts expires all pending promises whose timeoutAt <= now.
// Called before every handler invocation so handlers always see a consistent state.
func applyTimeouts(state *OriginState, now int64) {
	for _, sp := range state.Promises {
		if !sp.IsPending() || now < sp.TimeoutAt {
			continue
		}
		newState := "rejected_timedout"
		if sp.IsTimer() {
			newState = "resolved"
		}
		settlePromise(state, sp, newState, Value{}, sp.TimeoutAt)
	}
}

// settlePromise transitions sp to newState and fires all settlement side effects.
func settlePromise(state *OriginState, sp *storedPromise, newState string, value Value, now int64) {
	settled := now
	sp.State = newState
	sp.Value = value
	sp.SettledAt = &settled

	// Cancel the promise timeout schedule since the promise is now settled.
	purgePromiseTimeout(state, sp.ID)

	// EnqueueSettle: fulfill the associated task if the promise had a target address.
	if sp.HasTarget() {
		if task, ok := state.Tasks[sp.ID]; ok && task.State != "fulfilled" {
			task.State = "fulfilled"
			task.TTL = nil
			task.PID = nil
			task.TimeoutAt = nil
			purgeTaskTimeout(state, task.ID)
			// Remove the task from all callback lists it registered as an awaiter.
			for depID, awaiters := range state.Callbacks {
				filtered := awaiters[:0]
				for _, aid := range awaiters {
					if aid != sp.ID {
						filtered = append(filtered, aid)
					}
				}
				if len(filtered) == 0 {
					delete(state.Callbacks, depID)
				} else {
					state.Callbacks[depID] = filtered
				}
			}
		}
	}

	// EnqueueResume: wake each awaiter task by appending the settled promise ID to its
	// resumes queue. Suspended tasks transition back to pending with a retry timeout and execute message.
	for _, awaiterID := range state.Callbacks[sp.ID] {
		if task, ok := state.Tasks[awaiterID]; ok {
			task.Resumes = append(task.Resumes, sp.ID)
			if task.State == "suspended" {
				task.State = "pending"
				expiresAt := now + TaskRetryTTL
				task.TimeoutAt = &expiresAt
				upsertExecuteMsg(state, task)
				appendTaskTimeout(state, task, TaskTimeoutTypeRetry)
			}
		}
	}
	delete(state.Callbacks, sp.ID)

	// Send(Unblock): upsert UnblockMsg for each listener address.
	for _, addr := range state.Listeners[sp.ID] {
		upsertUnblockMsg(state, sp, addr)
	}
	delete(state.Listeners, sp.ID)
}

// appendPromiseTimeout registers a JetStream @at schedule for the promise's timeout.
func appendPromiseTimeout(state *OriginState, sp *storedPromise) {
	subject := promiseTimeoutSubject(sp.ID)
	scheduleAt := "@at " + time.UnixMilli(sp.TimeoutAt).UTC().Format(time.RFC3339)
	target := PublishSubject(state.Origin)

	type promiseTimeoutMsg struct {
		Kind string             `json:"kind"`
		Head RequestHead        `json:"head"`
		Data PromiseTimeoutData `json:"data"`
	}
	msg := promiseTimeoutMsg{
		Kind: "promise.timeout",
		Head: RequestHead{CorrID: newCorrID(), Version: Version, Origin: state.Origin},
		Data: PromiseTimeoutData{
			ID:        sp.ID,
			TimeoutAt: sp.TimeoutAt,
		},
	}
	b, _ := json.Marshal(msg)

	upsertTimeout(state, OutgoingTimeout{
		Op:         "publish",
		Subject:    subject,
		ScheduleAt: scheduleAt,
		Target:     target,
		Headers:    map[string]string{"Resonate-Reply-To": "resonate.internal.noreply"},
		Message:    b,
	})
}

// purgePromiseTimeout cancels any pending promise timeout schedule.
func purgePromiseTimeout(state *OriginState, promiseID string) {
	upsertTimeout(state, OutgoingTimeout{
		Op:      "purge",
		Subject: promiseTimeoutSubject(promiseID),
	})
}

func handlePromiseGet(state *OriginState, head *RequestHead, data *PromiseGetData, _ int64) []byte {
	sp, ok := state.Promises[data.ID]
	if !ok {
		return Response("promise.get", head.CorrID, 404, "not found")
	}
	return Response("promise.get", head.CorrID, 200, promiseData{Promise: sp.toPromise()})
}

// applyPromiseCreate creates a new promise or returns the existing one (idempotent).
// Returns (promise, task, created):
//   - promise is always the resulting promise (new or existing).
//   - task is the associated task if one exists after the call, nil otherwise.
//   - created is true if the promise was newly created (false if it already existed).
//
// Callers that need to enqueue an execute message should do so when
// created && task != nil && task.State == "pending".
//
// createdAt is the back-dated birth time of the promise; for schedule-fired promises
// this is the cron slot (firedAt), for all other callers it equals now.
// now is the current wall/tick time used to decide immediate settlement.
func applyPromiseCreate(state *OriginState, data *PromiseCreateData, createdAt, now int64) (*storedPromise, *storedTask, bool) {
	if existing, ok := state.Promises[data.ID]; ok {
		return existing, state.Tasks[data.ID], false
	}

	if data.Tags == nil {
		data.Tags = make(map[string]string)
	}

	isTimer := data.Tags["resonate:timer"] == "true"
	hasTarget := data.Tags["resonate:target"] != ""

	if now < *data.TimeoutAt {
		// t < o: create pending promise (rows 10, 24, 38, 52).
		sp := &storedPromise{Promise: Promise{
			ID:        data.ID,
			State:     "pending",
			Param:     data.Param,
			Tags:      data.Tags,
			TimeoutAt: *data.TimeoutAt,
			CreatedAt: createdAt,
		}}
		state.Promises[data.ID] = sp
		appendPromiseTimeout(state, sp)
		if hasTarget {
			expiresAt := now + TaskRetryTTL
			st := &storedTask{
				ID:        data.ID,
				State:     "pending",
				Version:   0,
				Resumes:   []string{},
				TimeoutAt: &expiresAt,
			}
			state.Tasks[data.ID] = st
			appendTaskTimeout(state, st, TaskTimeoutTypeRetry)
			return sp, st, true
		}
		return sp, nil, true
	}

	// t >= o: create immediately-settled promise (rows 11, 25, 39, 53).
	// min(createdAt, data.TimeoutAt) preserves the existing behaviour for normal
	// callers (createdAt == now >= timeoutAt → picks timeoutAt) while correctly
	// back-dating schedule-fired promises (createdAt == firedAt < timeoutAt → picks firedAt).
	newState := "rejected_timedout"
	if isTimer {
		newState = "resolved"
	}
	settled := *data.TimeoutAt
	sp := &storedPromise{Promise: Promise{
		ID:        data.ID,
		State:     newState,
		Param:     data.Param,
		Tags:      data.Tags,
		TimeoutAt: *data.TimeoutAt,
		CreatedAt: min(createdAt, *data.TimeoutAt),
		SettledAt: &settled,
	}}
	state.Promises[data.ID] = sp
	if hasTarget {
		st := &storedTask{
			ID:      data.ID,
			State:   "fulfilled",
			Version: 0,
			Resumes: []string{},
		}
		state.Tasks[data.ID] = st
		return sp, st, true
	}
	return sp, nil, true
}

// applyPromiseSettle settles a pending promise. Returns (404, nil) if the promise does not exist.
// Used by handlePromiseSettle and handleTaskFence/handleTaskFulfill.
func applyPromiseSettle(state *OriginState, data *PromiseSettleData, now int64) (int, *storedPromise) {
	sp, ok := state.Promises[data.ID]
	if !ok {
		return 404, nil
	}
	if sp.IsSettled() {
		return 200, sp
	}
	settlePromise(state, sp, data.State, data.Value, now)
	return 200, sp
}

// handlePromiseCreate implements transitions 10–65 from transitions-promises.md.
func handlePromiseCreate(state *OriginState, head *RequestHead, data *PromiseCreateData, now int64) []byte {
	sp, task, created := applyPromiseCreate(state, data, now, now)
	if created && task != nil && task.State == "pending" {
		upsertExecuteMsg(state, task)
	}
	return Response("promise.create", head.CorrID, 200, promiseData{Promise: sp.toPromise()})
}

// handlePromiseSettle implements transitions 66–92 from transitions-promises.md.
func handlePromiseSettle(state *OriginState, head *RequestHead, data *PromiseSettleData, now int64) []byte {
	status, sp := applyPromiseSettle(state, data, now)
	if status == 404 {
		return Response("promise.settle", head.CorrID, 404, "not found")
	}
	return Response("promise.settle", head.CorrID, 200, promiseData{Promise: sp.toPromise()})
}

// handlePromiseRegisterCallback implements transitions 93–121 from transitions-promises.md.
func handlePromiseRegisterCallback(state *OriginState, head *RequestHead, data *PromiseRegisterCallbackData, _ int64) []byte {
	awaited, ok := state.Promises[data.Awaited]
	if !ok {
		return Response("promise.register_callback", head.CorrID, 404, "awaited not found")
	}

	awaiter, ok := state.Promises[data.Awaiter]
	if !ok {
		return Response("promise.register_callback", head.CorrID, 422, "awaiter not found")
	}
	if !awaiter.HasTarget() {
		return Response("promise.register_callback", head.CorrID, 422, "awaiter has no target")
	}

	if awaited.IsPending() {
		// Register only if the awaiter itself is still pending (rows 96, 100, 104, 108).
		// If awaiter is already settled, registering a callback is a no-op (rows 97, 101, 105, 109).
		if awaiter.IsPending() {
			state.Callbacks[data.Awaited] = append(state.Callbacks[data.Awaited], data.Awaiter)
		}
		return Response("promise.register_callback", head.CorrID, 200, promiseData{Promise: awaited.toPromise()})
	}

	// Awaited is already settled: immediately fire EnqueueResume (rows 112, 115, 118, 121).
	if task, ok := state.Tasks[data.Awaiter]; ok {
		task.Resumes = append(task.Resumes, data.Awaited)
		if task.State == "suspended" {
			task.State = "pending"
		}
	}
	return Response("promise.register_callback", head.CorrID, 200, promiseData{Promise: awaited.toPromise()})
}

// addressValid reports whether a listener address is deliverable:
// http(s)://…, or poll://… carrying an @group (e.g. poll://any@default —
// a bare poll://default names no group and could never be routed).
func addressValid(a string) bool {
	return strings.HasPrefix(a, "http://") || strings.HasPrefix(a, "https://") ||
		(strings.HasPrefix(a, "poll://") && strings.Contains(a, "@"))
}

// handlePromiseRegisterListener implements transitions 122–130 from transitions-promises.md.
func handlePromiseRegisterListener(state *OriginState, head *RequestHead, data *PromiseRegisterListenerData, _ int64) []byte {
	// An undeliverable address is a malformed request, rejected before any
	// state is consulted (400 precedes the 404 on a missing promise).
	if !addressValid(data.Address) {
		return Response("promise.register_listener", head.CorrID, 400, "bad request")
	}
	awaited, ok := state.Promises[data.Awaited]
	if !ok {
		return Response("promise.register_listener", head.CorrID, 404, "not found")
	}
	if awaited.IsPending() {
		// Register listener (rows 123–126); Send(Unblock) will fire on settlement.
		state.Listeners[data.Awaited] = append(state.Listeners[data.Awaited], data.Address)
	}
	// If already settled: return as-is, no registration (rows 127–130).
	return Response("promise.register_listener", head.CorrID, 200, promiseData{Promise: awaited.toPromise()})
}
