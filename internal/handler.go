package internal

import (
	"encoding/json"

	"github.com/nats-io/nats.go"
)

// Dispatch applies pre-dispatch timeout expiry, then routes the request to the
// appropriate handler and returns the serialized response.
// js and kv are required only for debug.* request kinds; they may be nil otherwise.
// When debug is false, debug.* request kinds return 501.
func Dispatch(state *OriginState, req *RawRequest, headers nats.Header, js nats.JetStreamContext, kv nats.KeyValue, now int64, debug bool) []byte {
	if state != nil {
		applyTimeouts(state, now)
	}

	kind := req.Kind
	corrID := req.Head.CorrID

	switch kind {
	case "promise.get":
		var data PromiseGetData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseGet(state, &req.Head, &data, now)

	case "promise.create":
		var data PromiseCreateData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if req.Head.Origin != "" && data.Tags["resonate:origin"] != "" &&
			req.Head.Origin != data.Tags["resonate:origin"] {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseCreate(state, &req.Head, &data, now)

	case "promise.settle":
		var data PromiseSettleData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseSettle(state, &req.Head, &data, now)

	case "promise.register_callback":
		var data PromiseRegisterCallbackData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if data.Awaited == data.Awaiter {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseRegisterCallback(state, &req.Head, &data, now)

	case "promise.register_listener":
		var data PromiseRegisterListenerData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseRegisterListener(state, &req.Head, &data, now)

	case "task.get":
		var data TaskGetData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskGet(state, &req.Head, &data, now)

	case "task.create":
		var data TaskCreateData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		var actionReq RawRequest
		if err := json.Unmarshal(data.Action, &actionReq); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		var actionData PromiseCreateData
		if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&actionData); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if actionData.Tags == nil || actionData.Tags["resonate:target"] == "" {
			return Response(kind, corrID, 400, "bad request")
		}
		if req.Head.Origin != "" && actionData.Tags["resonate:origin"] != "" &&
			req.Head.Origin != actionData.Tags["resonate:origin"] {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskCreate(state, &req.Head, &data, now)

	case "task.acquire":
		var data TaskAcquireData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskAcquire(state, &req.Head, &data, now)

	case "task.release":
		var data TaskReleaseData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskRelease(state, &req.Head, &data, now)

	case "task.suspend":
		var data TaskSuspendData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		for _, rawAction := range data.Actions {
			var actionReq RawRequest
			if err := json.Unmarshal(rawAction, &actionReq); err != nil {
				return Response(kind, corrID, 400, "bad request")
			}
			var actionData PromiseRegisterCallbackData
			if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
				return Response(kind, corrID, 400, "bad request")
			}
			if err := validate.Struct(&actionData); err != nil {
				return Response(kind, corrID, 400, "bad request")
			}
			if actionData.Awaiter != data.ID {
				return Response(kind, corrID, 400, "bad request")
			}
			if actionData.Awaited == data.ID {
				return Response(kind, corrID, 400, "bad request")
			}
		}
		return handleTaskSuspend(state, &req.Head, &data, now)

	case "task.halt":
		var data TaskHaltData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskHalt(state, &req.Head, &data, now)

	case "task.continue":
		var data TaskContinueData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskContinue(state, &req.Head, &data, now)

	case "task.fulfill":
		var data TaskFulfillData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		var actionReq RawRequest
		if err := json.Unmarshal(data.Action, &actionReq); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		var actionData PromiseSettleData
		if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&actionData); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if actionData.ID != data.ID {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskFulfill(state, &req.Head, &data, now)

	case "task.fence":
		var data TaskFenceData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		var actionReq RawRequest
		if err := json.Unmarshal(data.Action, &actionReq); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		switch actionReq.Kind {
		case "promise.create":
			var actionData PromiseCreateData
			if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
				return Response(kind, corrID, 400, "bad request")
			}
			if err := validate.Struct(&actionData); err != nil {
				return Response(kind, corrID, 400, "bad request")
			}
			if actionData.ID == data.ID {
				return Response(kind, corrID, 400, "bad request")
			}
			if actionReq.Head.Origin != "" && actionData.Tags["resonate:origin"] != "" &&
				actionReq.Head.Origin != actionData.Tags["resonate:origin"] {
				return Response(kind, corrID, 400, "bad request")
			}
		case "promise.settle":
			var actionData PromiseSettleData
			if err := json.Unmarshal(actionReq.Data, &actionData); err != nil {
				return Response(kind, corrID, 400, "bad request")
			}
			if err := validate.Struct(&actionData); err != nil {
				return Response(kind, corrID, 400, "bad request")
			}
			if actionData.ID == data.ID {
				return Response(kind, corrID, 400, "bad request")
			}
		default:
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskFence(state, &req.Head, &data, now)

	case "task.heartbeat":
		var data TaskHeartbeatData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskHeartbeat(state, &req.Head, &data, now)

	case "task.timeout":
		var data TaskTimeoutData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return nil
		}
		return handleTaskTimeout(state, &req.Head, &data, now)

	case "schedule.get":
		var data ScheduleGetData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleScheduleGet(state, &req.Head, &data, now)

	case "schedule.create":
		var data ScheduleCreateData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleScheduleCreate(state, &req.Head, &data, now)

	case "schedule.delete":
		var data ScheduleDeleteData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleScheduleDelete(state, &req.Head, &data, now)

	case "schedule.timeout":
		var data ScheduleTimeoutData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return nil
		}
		return handleScheduleTimeout(state, &req.Head, &data, headers.Get("Nats-Schedule-Next"), now)

	case "promise.timeout":
		// applyTimeouts already handled expiry; nothing more to do.
		return nil

	case "debug.start":
		if !debug {
			return Response(kind, corrID, 501, "not implemented")
		}
		return handleDebugStart(kv, &req.Head)

	case "debug.stop":
		if !debug {
			return Response(kind, corrID, 501, "not implemented")
		}
		return handleDebugStop(kv, &req.Head)

	case "debug.reset":
		if !debug {
			return Response(kind, corrID, 501, "not implemented")
		}
		return handleDebugReset(js, kv, &req.Head)

	case "debug.tick":
		if !debug {
			return Response(kind, corrID, 501, "not implemented")
		}
		var data DebugTickData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if err := validate.Struct(&data); err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		if req.Head.DebugTime != nil && data.Time != *req.Head.DebugTime {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleDebugTick(kv, &req.Head, &data)

	case "debug.snap":
		if !debug {
			return Response(kind, corrID, 501, "not implemented")
		}
		return handleDebugSnap(kv, &req.Head)

	default:
		return Response(kind, corrID, 400, "bad request")
	}
}
