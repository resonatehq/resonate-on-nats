package internal

import (
	"encoding/json"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// validatable is implemented by every request data struct. Validate carries the
// cross-field rules that struct tags cannot express; head is the head of the
// enclosing request, since several rules compare against it.
type validatable interface {
	Validate(head *RequestHead) error
}

// decode unmarshals raw into T, then applies struct-tag validation followed by
// the type's cross-field Validate rules. The PT constraint forces every
// decodable request type to implement Validate, so a new request kind cannot
// compile without one and silently skip validation.
func decode[T any, PT interface {
	*T
	validatable
}](raw json.RawMessage, head *RequestHead) (*T, error) {
	var data T
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, err
	}
	if err := validate.Struct(&data); err != nil {
		return nil, err
	}
	if err := PT(&data).Validate(head); err != nil {
		return nil, err
	}
	return &data, nil
}

// Dispatch applies pre-dispatch timeout expiry, then routes the request to the
// appropriate handler and returns the serialized response.
// js and kv are required only for debug.* request kinds; they may be nil otherwise.
// When debug is false, debug.* request kinds return 501.
func Dispatch(state *OriginState, req *RawRequest, headers nats.Header, js jetstream.JetStream, kv jetstream.KeyValue, now int64, debug bool) []byte {
	if state != nil {
		applyTimeouts(state, now)
	}

	kind := req.Kind
	corrID := req.Head.CorrID

	switch kind {
	case "promise.get":
		data, err := decode[PromiseGetData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseGet(state, &req.Head, data, now)

	case "promise.create":
		data, err := decode[PromiseCreateData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseCreate(state, &req.Head, data, now)

	case "promise.settle":
		data, err := decode[PromiseSettleData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseSettle(state, &req.Head, data, now)

	case "promise.register_callback":
		data, err := decode[PromiseRegisterCallbackData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseRegisterCallback(state, &req.Head, data, now)

	case "promise.register_listener":
		data, err := decode[PromiseRegisterListenerData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handlePromiseRegisterListener(state, &req.Head, data, now)

	case "task.get":
		data, err := decode[TaskGetData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskGet(state, &req.Head, data, now)

	case "task.create":
		data, err := decode[TaskCreateData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskCreate(state, &req.Head, data, now)

	case "task.acquire":
		data, err := decode[TaskAcquireData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskAcquire(state, &req.Head, data, now)

	case "task.release":
		data, err := decode[TaskReleaseData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskRelease(state, &req.Head, data, now)

	case "task.suspend":
		data, err := decode[TaskSuspendData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskSuspend(state, &req.Head, data, now)

	case "task.halt":
		data, err := decode[TaskHaltData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskHalt(state, &req.Head, data, now)

	case "task.continue":
		data, err := decode[TaskContinueData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskContinue(state, &req.Head, data, now)

	case "task.fulfill":
		data, err := decode[TaskFulfillData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskFulfill(state, &req.Head, data, now)

	case "task.fence":
		data, err := decode[TaskFenceData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskFence(state, &req.Head, data, now)

	case "task.heartbeat":
		data, err := decode[TaskHeartbeatData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleTaskHeartbeat(state, &req.Head, data, now)

	case "task.timeout":
		// Broker-scheduled message with no client to answer: bad input is
		// dropped rather than answered with a 400, so this stays hand-rolled.
		var data TaskTimeoutData
		if err := json.Unmarshal(req.Data, &data); err != nil {
			return nil
		}
		return handleTaskTimeout(state, &req.Head, &data, now)

	case "schedule.get":
		data, err := decode[ScheduleGetData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleScheduleGet(state, &req.Head, data, now)

	case "schedule.create":
		data, err := decode[ScheduleCreateData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleScheduleCreate(state, &req.Head, data, now)

	case "schedule.delete":
		data, err := decode[ScheduleDeleteData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleScheduleDelete(state, &req.Head, data, now)

	case "schedule.timeout":
		// Broker-scheduled message with no client to answer: bad input is
		// dropped rather than answered with a 400, so this stays hand-rolled.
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
		data, err := decode[DebugTickData](req.Data, &req.Head)
		if err != nil {
			return Response(kind, corrID, 400, "bad request")
		}
		return handleDebugTick(kv, &req.Head, data)

	case "debug.snap":
		if !debug {
			return Response(kind, corrID, 501, "not implemented")
		}
		return handleDebugSnap(kv, &req.Head)

	default:
		return Response(kind, corrID, 400, "bad request")
	}
}
