package internal

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
)

// upsertTimeout replaces any existing timeout with the same subject, or appends if none exists.
func upsertTimeout(state *OriginState, t OutgoingTimeout) {
	for i, existing := range state.Timeouts {
		if existing.Subject == t.Subject {
			state.Timeouts[i] = t
			return
		}
	}
	state.Timeouts = append(state.Timeouts, t)
}

// upsertMessage replaces any existing message with the same key, or appends if none exists.
func upsertMessage(state *OriginState, key, address string, message json.RawMessage) {
	for i, m := range state.Messages {
		if m.Key == key {
			state.Messages[i] = OutgoingMessage{Key: key, Address: address, Message: message}
			return
		}
	}
	state.Messages = append(state.Messages, OutgoingMessage{Key: key, Address: address, Message: message})
}

// appendExecuteMsg upserts an execute message for the task into the outbox, replacing any
// prior execute message for the same task (keyed by task ID).
func appendExecuteMsg(state *OriginState, task *storedTask) {
	p, ok := state.Promises[task.ID]
	if !ok || p.Tags == nil {
		return
	}
	addr := p.Tags["resonate:target"]
	if addr == "" {
		return
	}
	msg := ExecuteMsg{
		Kind: "execute",
		Data: ExecuteMsgData{Task: ExecuteMsgTaskRef{ID: task.ID, Version: task.Version}},
	}
	b, _ := json.Marshal(msg)
	upsertMessage(state, "execute:"+task.ID, addr, b)
}

// appendUnblockMsg upserts an unblock message for a single listener address.
func appendUnblockMsg(state *OriginState, sp *storedPromise, addr string) {
	msg := UnblockMsg{
		Kind: "unblock",
		Data: UnblockMsgData{Promise: sp.toPromise()},
	}
	b, _ := json.Marshal(msg)
	upsertMessage(state, "unblock:"+sp.ID+":"+addr, addr, b)
}

// appendTaskTimeout registers a JetStream @at schedule for the task's timeout.
func appendTaskTimeout(state *OriginState, task *storedTask, timeoutType int) {
	if task.TimeoutAt == nil {
		return
	}
	subject := taskTimeoutSubject(task.ID)
	scheduleAt := "@at " + time.UnixMilli(*task.TimeoutAt).UTC().Format(time.RFC3339)
	target := SubjectPrefix + "." + state.Origin

	type taskTimeoutMsg struct {
		Kind string          `json:"kind"`
		Head RequestHead     `json:"head"`
		Data TaskTimeoutData `json:"data"`
	}
	msg := taskTimeoutMsg{
		Kind: "task.timeout",
		Head: RequestHead{CorrID: newCorrID(), Version: Version, Origin: state.Origin},
		Data: TaskTimeoutData{
			ID:        task.ID,
			Version:   task.Version,
			Type:      timeoutType,
			TimeoutAt: *task.TimeoutAt,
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

// purgeTaskTimeout cancels any pending task timeout schedule.
func purgeTaskTimeout(state *OriginState, taskID string) {
	upsertTimeout(state, OutgoingTimeout{
		Op:      "purge",
		Subject: taskTimeoutSubject(taskID),
	})
}

// preloadPromises returns all promises sharing the same resonate:branch as the task's promise,
// excluding the task's own promise (which is already in the response's promise field).
func preloadPromises(state *OriginState, taskID string) []*Promise {
	result := []*Promise{}
	p, ok := state.Promises[taskID]
	if !ok || p.Tags == nil {
		return result
	}
	branch := p.Tags["resonate:branch"]
	if branch == "" {
		return result
	}
	for _, sp := range state.Promises {
		if sp.ID != taskID && sp.Tags != nil && sp.Tags["resonate:branch"] == branch {
			result = append(result, sp.toPromise())
		}
	}
	return result
}

type taskData struct {
	Task *Task `json:"task"`
}

type taskWithPreload struct {
	Task    *Task      `json:"task"`
	Promise *Promise   `json:"promise"`
	Preload []*Promise `json:"preload"`
}

type suspendResumeData struct {
	Preload []*Promise `json:"preload"`
}

type innerActionRes struct {
	Kind string       `json:"kind"`
	Head ResponseHead `json:"head"`
	Data promiseData  `json:"data"`
}

type fenceResData struct {
	Action  *innerActionRes `json:"action,omitempty"`
	Preload []*Promise      `json:"preload"`
}

// handleTaskGet implements transitions 1–6.
func handleTaskGet(state *OriginState, head *RequestHead, data *TaskGetData, _ int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.get", head.CorrID, 404, "not found")
	}
	return Response("task.get", head.CorrID, 200, taskData{Task: task.toTask()})
}

// handleTaskCreate implements transitions 7–14.
func handleTaskCreate(state *OriginState, head *RequestHead, data *TaskCreateData, now int64) []byte {
	var actionReq RawRequest
	if err := json.Unmarshal(data.Action, &actionReq); err != nil {
		return Response("task.create", head.CorrID, 400, "bad action")
	}
	var actionData PromiseCreateData
	if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
		return Response("task.create", head.CorrID, 400, "bad action data")
	}

	taskID := actionData.ID

	// Promise exists but task does not → 422 (promise is incompatible with task semantics).
	if _, promiseOK := state.Promises[taskID]; promiseOK {
		if _, taskOK := state.Tasks[taskID]; !taskOK {
			return Response("task.create", head.CorrID, 422, "promise exists without associated task")
		}
	}

	// Task already exists (rows 10–14).
	if task, ok := state.Tasks[taskID]; ok {
		switch task.State {
		case "pending":
			// Row 10: re-acquire the pending task.
			purgeTaskTimeout(state, task.ID)
			task.State = "acquired"
			task.Version++
			task.Resumes = []string{}
			ttl := data.TTL
			pid := data.PID
			task.TTL = &ttl
			task.PID = &pid
			expiresAt := now + data.TTL
			task.TimeoutAt = &expiresAt
			appendTaskTimeout(state, task, TaskTimeoutTypeLease)
			return Response("task.create", head.CorrID, 200, taskWithPreload{
				Task:    task.toTask(),
				Promise: state.Promises[taskID].toPromise(),
				Preload: preloadPromises(state, taskID),
			})
		case "fulfilled":
			// Row 14: idempotent return.
			return Response("task.create", head.CorrID, 200, taskWithPreload{
				Task:    task.toTask(),
				Promise: state.Promises[taskID].toPromise(),
				Preload: preloadPromises(state, taskID),
			})
		default:
			// Rows 11–13: acquired/suspended/halted → 409.
			return Response("task.create", head.CorrID, 409, "task already exists in conflicting state")
		}
	}

	// Task does not exist: create promise + task atomically (rows 7–8).
	sp, _, _ := applyPromiseCreate(state, &actionData, now, now)

	ttl := data.TTL
	pid := data.PID

	if sp.IsPending() {
		// Row 7: promise pending → create acquired task.
		expiresAt := now + data.TTL
		task := &storedTask{
			ID:        taskID,
			State:     "acquired",
			Version:   1,
			Resumes:   []string{},
			TTL:       &ttl,
			PID:       &pid,
			TimeoutAt: &expiresAt,
		}
		state.Tasks[taskID] = task
		appendTaskTimeout(state, task, TaskTimeoutTypeLease)
		return Response("task.create", head.CorrID, 200, taskWithPreload{
			Task:    task.toTask(),
			Promise: sp.toPromise(),
			Preload: preloadPromises(state, taskID),
		})
	}

	// Row 8: promise already settled (timeoutAt <= now) → create fulfilled task.
	task := &storedTask{
		ID:      taskID,
		State:   "fulfilled",
		Version: 0,
		Resumes: []string{},
	}
	state.Tasks[taskID] = task
	return Response("task.create", head.CorrID, 200, taskWithPreload{
		Task:    task.toTask(),
		Promise: sp.toPromise(),
		Preload: preloadPromises(state, taskID),
	})
}

// handleTaskAcquire implements transitions 15–24.
func handleTaskAcquire(state *OriginState, head *RequestHead, data *TaskAcquireData, now int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.acquire", head.CorrID, 404, "not found")
	}
	// Row 16: pending + version matches → acquired. All other cases → 409.
	if task.State != "pending" || task.Version != *data.Version {
		return Response("task.acquire", head.CorrID, 409, "conflict")
	}
	purgeTaskTimeout(state, task.ID)
	task.State = "acquired"
	task.Version++
	task.Resumes = []string{}
	ttl := data.TTL
	pid := data.PID
	task.TTL = &ttl
	task.PID = &pid
	expiresAt := now + data.TTL
	task.TimeoutAt = &expiresAt
	appendTaskTimeout(state, task, TaskTimeoutTypeLease)
	return Response("task.acquire", head.CorrID, 200, taskWithPreload{
		Task:    task.toTask(),
		Promise: state.Promises[data.ID].toPromise(),
		Preload: preloadPromises(state, data.ID),
	})
}

// handleTaskRelease implements transitions 25–34.
func handleTaskRelease(state *OriginState, head *RequestHead, data *TaskReleaseData, now int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.release", head.CorrID, 404, "not found")
	}
	// Row 28: acquired + version matches → pending. All other cases → 409.
	if task.State != "acquired" || task.Version != *data.Version {
		return Response("task.release", head.CorrID, 409, "conflict")
	}
	task.State = "pending"
	task.TTL = nil
	task.PID = nil
	expiresAt := now + TaskRetryTTL
	task.TimeoutAt = &expiresAt
	appendExecuteMsg(state, task)
	appendTaskTimeout(state, task, TaskTimeoutTypeRetry)
	return Response("task.release", head.CorrID, 200, struct{}{})
}

// handleTaskSuspend implements transitions 35–46.
func handleTaskSuspend(state *OriginState, head *RequestHead, data *TaskSuspendData, _ int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.suspend", head.CorrID, 404, "not found")
	}
	if task.State != "acquired" || task.Version != *data.Version {
		return Response("task.suspend", head.CorrID, 409, "conflict")
	}
	// Parse all actions (row 38: 422 if any awaited promise not found).
	awaitedIDs := make([]string, 0, len(data.Actions))
	for _, rawAction := range data.Actions {
		var actionReq RawRequest
		if err := json.Unmarshal(rawAction, &actionReq); err != nil {
			return Response("task.suspend", head.CorrID, 400, "bad action")
		}
		var actionData PromiseRegisterCallbackData
		if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
			return Response("task.suspend", head.CorrID, 400, "bad action data")
		}
		if _, exists := state.Promises[actionData.Awaited]; !exists {
			return Response("task.suspend", head.CorrID, 422, "awaited promise not found")
		}
		awaitedIDs = append(awaitedIDs, actionData.Awaited)
	}

	// Row 39: existing resumes or any awaited already settled → 300 (resume immediately).
	shouldResume := len(task.Resumes) > 0
	if !shouldResume {
		for _, id := range awaitedIDs {
			if state.Promises[id].IsSettled() {
				shouldResume = true
				break
			}
		}
	}
	if shouldResume {
		task.Resumes = []string{}
		return Response("task.suspend", head.CorrID, 300, suspendResumeData{
			Preload: preloadPromises(state, data.ID),
		})
	}

	// Row 40: all pending → register callbacks and suspend.
	for _, id := range awaitedIDs {
		state.Callbacks[id] = append(state.Callbacks[id], data.ID)
	}
	task.State = "suspended"
	task.TTL = nil
	task.PID = nil
	task.Resumes = []string{}
	task.TimeoutAt = nil
	purgeTaskTimeout(state, task.ID)
	return Response("task.suspend", head.CorrID, 200, struct{}{})
}

// handleTaskHalt implements transitions 47–52.
func handleTaskHalt(state *OriginState, head *RequestHead, data *TaskHaltData, _ int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.halt", head.CorrID, 404, "not found")
	}
	// Row 52: fulfilled → 409.
	if task.State == "fulfilled" {
		return Response("task.halt", head.CorrID, 409, "task is fulfilled")
	}
	// Rows 48–51: pending/acquired/suspended/halted → halted (idempotent).
	task.State = "halted"
	task.TTL = nil
	task.PID = nil
	task.TimeoutAt = nil
	purgeTaskTimeout(state, task.ID)
	return Response("task.halt", head.CorrID, 200, struct{}{})
}

// handleTaskContinue implements transitions 53–58.
func handleTaskContinue(state *OriginState, head *RequestHead, data *TaskContinueData, now int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.continue", head.CorrID, 404, "not found")
	}
	// Row 57: halted → pending. All other states → 409.
	if task.State != "halted" {
		return Response("task.continue", head.CorrID, 409, "task is not halted")
	}
	task.State = "pending"
	expiresAt := now + TaskRetryTTL
	task.TimeoutAt = &expiresAt
	appendExecuteMsg(state, task)
	appendTaskTimeout(state, task, TaskTimeoutTypeRetry)
	return Response("task.continue", head.CorrID, 200, struct{}{})
}

// handleTaskFulfill implements transitions 59–68.
func handleTaskFulfill(state *OriginState, head *RequestHead, data *TaskFulfillData, now int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.fulfill", head.CorrID, 404, "not found")
	}
	// Row 62: acquired + version matches → fulfilled. All other cases → 409.
	if task.State != "acquired" || task.Version != *data.Version {
		return Response("task.fulfill", head.CorrID, 409, "conflict")
	}

	var actionReq RawRequest
	if err := json.Unmarshal(data.Action, &actionReq); err != nil {
		return Response("task.fulfill", head.CorrID, 400, "bad action")
	}
	var actionData PromiseSettleData
	if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
		return Response("task.fulfill", head.CorrID, 400, "bad action data")
	}

	// Transition task to fulfilled before settling the promise so that
	// settlePromise's EnqueueSettle side effect sees it already fulfilled.
	task.State = "fulfilled"
	task.TTL = nil
	task.PID = nil
	task.Resumes = []string{}
	task.TimeoutAt = nil
	purgeTaskTimeout(state, task.ID)

	status, sp := applyPromiseSettle(state, &actionData, now)
	if status == 404 {
		return Response("task.fulfill", head.CorrID, 404, "promise not found")
	}
	return Response("task.fulfill", head.CorrID, 200, promiseData{Promise: sp.toPromise()})
}

// handleTaskFence implements transitions 69–78 and the fence sub-transitions.
func handleTaskFence(state *OriginState, head *RequestHead, data *TaskFenceData, now int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return Response("task.fence", head.CorrID, 404, "not found")
	}
	// Row 72: acquired + version matches → execute fenced action. All other cases → 409.
	if task.State != "acquired" || task.Version != *data.Version {
		return Response("task.fence", head.CorrID, 409, "conflict")
	}

	var actionReq RawRequest
	if err := json.Unmarshal(data.Action, &actionReq); err != nil {
		return Response("task.fence", head.CorrID, 400, "bad action")
	}

	if actionReq.Head.Origin != "" && actionReq.Head.Origin != state.Origin {
		addr := "nats://" + SubjectPrefix + "." + base64.RawURLEncoding.EncodeToString([]byte(actionReq.Head.Origin))
		state.Messages = append(state.Messages, OutgoingMessage{
			Key:     fmt.Sprintf("%s:%s:%s", actionReq.Kind, data.ID, actionReq.Head.CorrID),
			Address: addr,
			Headers: map[string]string{"Resonate-Reply-To": "resonate.internal.noreply"},
			Message: data.Action,
			Confirm: true,
		})
		return Response("task.fence", head.CorrID, 200, fenceResData{
			Preload: preloadPromises(state, data.ID),
		})
	}

	var actionStatus int
	var actionPromise *storedPromise

	switch actionReq.Kind {
	case "promise.create":
		var actionData PromiseCreateData
		if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
			return Response("task.fence", head.CorrID, 400, "bad action data")
		}
		var childTask *storedTask
		var created bool
		actionPromise, childTask, created = applyPromiseCreate(state, &actionData, now, now)
		if created && childTask != nil && childTask.State == "pending" {
			appendExecuteMsg(state, childTask)
		}
		actionStatus = 200

	case "promise.settle":
		var actionData PromiseSettleData
		if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
			return Response("task.fence", head.CorrID, 400, "bad action data")
		}
		actionStatus, actionPromise = applyPromiseSettle(state, &actionData, now)

	default:
		return Response("task.fence", head.CorrID, 400, "unsupported action kind")
	}

	var ap *Promise
	if actionPromise != nil {
		ap = actionPromise.toPromise()
	}
	return Response("task.fence", head.CorrID, 200, fenceResData{
		Action: &innerActionRes{
			Kind: actionReq.Kind,
			Head: ResponseHead{CorrID: head.CorrID, Status: actionStatus, Version: Version},
			Data: promiseData{Promise: ap},
		},
		Preload: preloadPromises(state, data.ID),
	})
}

// handleTaskHeartbeat implements transitions 79–88.
// Heartbeat always returns 200; only acquired tasks with matching version get their lease updated.
func handleTaskHeartbeat(state *OriginState, head *RequestHead, data *TaskHeartbeatData, now int64) []byte {
	for _, item := range data.Tasks {
		task, ok := state.Tasks[item.ID]
		if !ok {
			continue // Row 79: not found → no-op
		}
		// Row 82: acquired + version matches → extend lease.
		if task.State == "acquired" && task.Version == item.Version && task.TTL != nil {
			expiresAt := now + *task.TTL
			task.TimeoutAt = &expiresAt
			appendTaskTimeout(state, task, TaskTimeoutTypeLease)
		}
		// All other cases are no-ops (rows 80–81, 83–88).
	}
	return Response("task.heartbeat", head.CorrID, 200, struct{}{})
}

// handleTaskTimeout handles proactive task timeout delivery from the JetStream scheduler.
func handleTaskTimeout(state *OriginState, head *RequestHead, data *TaskTimeoutData, now int64) []byte {
	task, ok := state.Tasks[data.ID]
	if !ok {
		return nil
	}

	switch data.Type {
	case TaskTimeoutTypeRetry:
		if task.State != "pending" || task.Version != data.Version || task.TimeoutAt == nil || *task.TimeoutAt != data.TimeoutAt {
			return nil
		}
		expiresAt := now + TaskRetryTTL
		task.TimeoutAt = &expiresAt
		appendExecuteMsg(state, task)
		appendTaskTimeout(state, task, TaskTimeoutTypeRetry)

	case TaskTimeoutTypeLease:
		if task.State != "acquired" || task.Version != data.Version || task.TimeoutAt == nil || *task.TimeoutAt != data.TimeoutAt {
			return nil
		}
		task.State = "pending"
		task.TTL = nil
		task.PID = nil
		expiresAt := now + TaskRetryTTL
		task.TimeoutAt = &expiresAt
		appendExecuteMsg(state, task)
		appendTaskTimeout(state, task, TaskTimeoutTypeRetry)
	}
	return nil
}
