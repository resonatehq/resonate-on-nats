package internal

import "encoding/json"

type promiseData struct {
	Promise *Promise `json:"promise"`
}

// applyTimeouts expires all pending promises whose timeoutAt <= now.
// Called before every handler invocation so handlers always see a consistent state.
func applyTimeouts(state *OriginState, now int64) {
	for _, p := range state.Promises {
		if !p.IsPending() || now < p.TimeoutAt {
			continue
		}
		newState := "rejected_timedout"
		if p.IsTimer() {
			newState = "resolved"
		}
		settlePromise(state, p, newState, Value{}, p.TimeoutAt)
	}
}

// settlePromise transitions p to newState and fires all settlement side effects.
func settlePromise(state *OriginState, p *Promise, newState string, value Value, now int64) {
	settled := now
	p.State = newState
	p.Value = value
	p.SettledAt = &settled

	// EnqueueSettle: fulfill the associated task if the promise had a target address.
	if p.HasTarget() {
		if task, ok := state.Tasks[p.ID]; ok && task.State != "fulfilled" {
			task.State = "fulfilled"
			task.TTL = nil
			task.PID = nil
			delete(state.RetryTimeouts, p.ID)
			delete(state.Leases, p.ID)
			// Remove the task from all callback lists it registered as an awaiter.
			for depID, awaiters := range state.Callbacks {
				filtered := awaiters[:0]
				for _, aid := range awaiters {
					if aid != p.ID {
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
	for _, awaiterID := range state.Callbacks[p.ID] {
		if task, ok := state.Tasks[awaiterID]; ok {
			task.Resumes = append(task.Resumes, p.ID)
			if task.State == "suspended" {
				task.State = "pending"
				state.RetryTimeouts[awaiterID] = now + TaskRetryTTL
				appendExecuteMsg(state, task)
			}
		}
	}
	delete(state.Callbacks, p.ID)

	// Send(Unblock): append UnblockMsg to state.Messages for each listener address.
	for _, addr := range state.Listeners[p.ID] {
		msg := UnblockMsg{
			Kind: "unblock",
			Data: UnblockMsgData{Promise: p},
		}
		b, _ := json.Marshal(msg)
		state.Messages = append(state.Messages, OutgoingMessage{Address: addr, Message: b})
	}
	delete(state.Listeners, p.ID)
}

func handlePromiseGet(state *OriginState, head *RequestHead, data *PromiseGetData, _ int64) []byte {
	p, ok := state.Promises[data.ID]
	if !ok {
		return Response("promise.get", head.CorrID, 404, "not found")
	}
	return Response("promise.get", head.CorrID, 200, promiseData{Promise: p})
}

// applyPromiseCreate creates a new promise or returns the existing one (idempotent).
// Returns (promise, true) if the promise already existed, (promise, false) if newly created.
// Used by handlePromiseCreate and handleTaskFence.
// applyTimeouts has already run, so any previously-pending promise that timed out
// is already settled; the only non-trivial case is a brand-new promise.
//
// createdAt is the back-dated birth time of the promise; for schedule-fired promises
// this is the cron slot (firedAt), for all other callers it equals now.
// now is the current wall/tick time used to decide immediate settlement.
func applyPromiseCreate(state *OriginState, data *PromiseCreateData, createdAt, now int64) (*Promise, bool) {
	if existing, ok := state.Promises[data.ID]; ok {
		return existing, true
	}

	if data.Tags == nil {
		data.Tags = make(map[string]string)
	}

	isTimer := data.Tags["resonate:timer"] == "true"
	hasTarget := data.Tags["resonate:target"] != ""

	if now < *data.TimeoutAt {
		// t < o: create pending promise (rows 10, 24, 38, 52).
		p := &Promise{
			ID:        data.ID,
			State:     "pending",
			Param:     data.Param,
			Tags:      data.Tags,
			TimeoutAt: *data.TimeoutAt,
			CreatedAt: createdAt,
		}
		state.Promises[data.ID] = p
		if hasTarget {
			_ = isTimer
			task := &Task{
				ID:      data.ID,
				State:   "pending",
				Version: 0,
				Resumes: []string{},
			}
			state.Tasks[data.ID] = task
			state.RetryTimeouts[data.ID] = now + TaskRetryTTL
		}
		return p, false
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
	p := &Promise{
		ID:        data.ID,
		State:     newState,
		Param:     data.Param,
		Tags:      data.Tags,
		TimeoutAt: *data.TimeoutAt,
		CreatedAt: min(createdAt, *data.TimeoutAt),
		SettledAt: &settled,
	}
	state.Promises[data.ID] = p
	if hasTarget {
		task := &Task{
			ID:      data.ID,
			State:   "fulfilled",
			Version: 0,
			Resumes: []string{},
		}
		state.Tasks[data.ID] = task
	}
	return p, false
}

// applyPromiseSettle settles a pending promise. Returns (404, nil) if the promise does not exist.
// Used by handlePromiseSettle and handleTaskFence/handleTaskFulfill.
func applyPromiseSettle(state *OriginState, data *PromiseSettleData, now int64) (int, *Promise) {
	p, ok := state.Promises[data.ID]
	if !ok {
		return 404, nil
	}
	if p.IsSettled() {
		return 200, p
	}
	settlePromise(state, p, data.State, data.Value, now)
	return 200, p
}

// handlePromiseCreate implements transitions 10–65 from transitions-promises.md.
func handlePromiseCreate(state *OriginState, head *RequestHead, data *PromiseCreateData, now int64) []byte {
	p, existed := applyPromiseCreate(state, data, now, now)
	if !existed {
		if task, ok := state.Tasks[data.ID]; ok && task.State == "pending" {
			appendExecuteMsg(state, task)
		}
	}
	return Response("promise.create", head.CorrID, 200, promiseData{Promise: p})
}

// handlePromiseSettle implements transitions 66–92 from transitions-promises.md.
func handlePromiseSettle(state *OriginState, head *RequestHead, data *PromiseSettleData, now int64) []byte {
	status, p := applyPromiseSettle(state, data, now)
	if status == 404 {
		return Response("promise.settle", head.CorrID, 404, "not found")
	}
	return Response("promise.settle", head.CorrID, 200, promiseData{Promise: p})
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
		return Response("promise.register_callback", head.CorrID, 200, promiseData{Promise: awaited})
	}

	// Awaited is already settled: immediately fire EnqueueResume (rows 112, 115, 118, 121).
	if task, ok := state.Tasks[data.Awaiter]; ok {
		task.Resumes = append(task.Resumes, data.Awaited)
		if task.State == "suspended" {
			task.State = "pending"
		}
	}
	return Response("promise.register_callback", head.CorrID, 200, promiseData{Promise: awaited})
}

// handlePromiseRegisterListener implements transitions 122–130 from transitions-promises.md.
func handlePromiseRegisterListener(state *OriginState, head *RequestHead, data *PromiseRegisterListenerData, _ int64) []byte {
	awaited, ok := state.Promises[data.Awaited]
	if !ok {
		return Response("promise.register_listener", head.CorrID, 404, "not found")
	}
	if awaited.IsPending() {
		// Register listener (rows 123–126); Send(Unblock) will fire on settlement.
		state.Listeners[data.Awaited] = append(state.Listeners[data.Awaited], data.Address)
	}
	// If already settled: return as-is, no registration (rows 127–130).
	return Response("promise.register_listener", head.CorrID, 200, promiseData{Promise: awaited})
}
