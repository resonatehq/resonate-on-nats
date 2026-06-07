package internal

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

const testNow = int64(32_503_680_000_000)
const testTimeoutAt = testNow + 3_600_000

// ---- infrastructure ----

func startNATS(t *testing.T) string {
	t.Helper()
	opts := &natsserver.Options{
		JetStream: true,
		Port:      -1,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	}
	s, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatalf("new nats server: %v", err)
	}
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats server not ready")
	}
	t.Cleanup(s.Shutdown)
	return s.ClientURL()
}

func connectNATS(t *testing.T, url string) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func startResonate(t *testing.T, url string) {
	t.Helper()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("resonate connect: %v", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := EnsureStream(js, 16); err != nil {
		t.Fatalf("ensure stream: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		nc.Drain() //nolint
	})
	go Serve(ctx, nc, js, 16, nil, "", false) //nolint
	time.Sleep(200 * time.Millisecond)
}

type rawReq struct {
	Kind string      `json:"kind"`
	Head RequestHead `json:"head"`
	Data any         `json:"data"`
}

type rawResp struct {
	Kind string          `json:"kind"`
	Head ResponseHead    `json:"head"`
	Data json.RawMessage `json:"data"`
}

func sendRequest(t *testing.T, nc *nats.Conn, origin, kind string, data any) rawResp {
	t.Helper()
	dt := testNow
	req := rawReq{
		Kind: kind,
		Head: RequestHead{
			CorrID:    "test-corr",
			Version:   Version,
			Origin:    origin,
			DebugTime: &dt,
		},
		Data: data,
	}
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	inbox := nats.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		t.Fatalf("subscribe inbox: %v", err)
	}
	defer sub.Unsubscribe() //nolint

	if err := nc.PublishMsg(&nats.Msg{
		Subject: PublishSubject(origin),
		Header:  nats.Header{"Resonate-Reply-To": []string{inbox}},
		Data:    b,
	}); err != nil {
		t.Fatalf("publish %s: %v", kind, err)
	}

	msg, err := sub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("await response %s: %v", kind, err)
	}
	var resp rawResp
	if err := json.Unmarshal(msg.Data, &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	return resp
}

func assertData(t *testing.T, resp rawResp, want any) {
	t.Helper()
	// Re-marshal want to JSON, unmarshal back into same type, then compare.
	wantBytes, _ := json.Marshal(want)
	// Unmarshal both into map for comparison.
	var gotMap, wantMap any
	json.Unmarshal(resp.Data, &gotMap)  //nolint
	json.Unmarshal(wantBytes, &wantMap) //nolint
	if !reflect.DeepEqual(gotMap, wantMap) {
		t.Errorf("data mismatch:\n got:  %s\n want: %s", resp.Data, wantBytes)
	}
}

// ---- tests ----

func TestHarness(t *testing.T) {
	url := startNATS(t)
	nc := connectNATS(t, url)
	startResonate(t, url)

	t.Run("promises", func(t *testing.T) { testPromises(t, nc) })
	t.Run("tasks_fulfill", func(t *testing.T) { testTasksFulfill(t, nc) })
	t.Run("tasks_acquire", func(t *testing.T) { testTasksAcquire(t, nc) })
	t.Run("tasks_suspend", func(t *testing.T) { testTasksSuspend(t, nc) })
	t.Run("tasks_halt", func(t *testing.T) { testTasksHalt(t, nc) })
	t.Run("schedules", func(t *testing.T) { testSchedules(t, nc) })
	t.Run("stubs", func(t *testing.T) { testStubs(t, nc) })
}

// ---- promises ----

func testPromises(t *testing.T, nc *nats.Conn) {
	origin := "harness-promises"

	settledAt := testNow

	// Step 1: create p/a
	resp := sendRequest(t, nc, origin, "promise.create", PromiseCreateData{
		ID:        "p/a",
		TimeoutAt: ptr64(testTimeoutAt),
		Tags:      map[string]string{},
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step1 status: got %d", resp.Head.Status)
	}
	wantPA := Promise{
		ID:        "p/a",
		State:     "pending",
		Param:     Value{},
		Value:     Value{},
		Tags:      map[string]string{},
		TimeoutAt: testTimeoutAt,
		CreatedAt: testNow,
	}
	assertData(t, resp, promiseData{Promise: &wantPA})

	// Step 2: get p/a
	resp = sendRequest(t, nc, origin, "promise.get", PromiseGetData{ID: "p/a"})
	if resp.Head.Status != 200 {
		t.Fatalf("step2 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, promiseData{Promise: &wantPA})

	// Step 3: create p/b with resonate:target
	resp = sendRequest(t, nc, origin, "promise.create", PromiseCreateData{
		ID:        "p/b",
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: ptr64(testTimeoutAt),
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step3 status: got %d", resp.Head.Status)
	}
	wantPB := Promise{
		ID:        "p/b",
		State:     "pending",
		Param:     Value{},
		Value:     Value{},
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: testTimeoutAt,
		CreatedAt: testNow,
	}
	assertData(t, resp, promiseData{Promise: &wantPB})

	// Step 4: register_callback awaiter=p/b, awaited=p/a → returns p/a
	resp = sendRequest(t, nc, origin, "promise.register_callback", PromiseRegisterCallbackData{
		Awaiter: "p/b",
		Awaited: "p/a",
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step4 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, promiseData{Promise: &wantPA})

	// Step 5: register_listener awaited=p/a, address=some.address → returns p/a
	resp = sendRequest(t, nc, origin, "promise.register_listener", PromiseRegisterListenerData{
		Awaited: "p/a",
		Address: "some.address",
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step5 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, promiseData{Promise: &wantPA})

	// Step 6: settle p/a → resolved
	resp = sendRequest(t, nc, origin, "promise.settle", PromiseSettleData{
		ID:    "p/a",
		State: "resolved",
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step6 status: got %d", resp.Head.Status)
	}
	wantPA.State = "resolved"
	wantPA.SettledAt = &settledAt
	assertData(t, resp, promiseData{Promise: &wantPA})

	// Step 7: get p/a → settled state persisted
	resp = sendRequest(t, nc, origin, "promise.get", PromiseGetData{ID: "p/a"})
	if resp.Head.Status != 200 {
		t.Fatalf("step7 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, promiseData{Promise: &wantPA})
}

// ---- tasks: create/heartbeat/fulfill ----

func testTasksFulfill(t *testing.T, nc *nats.Conn) {
	origin := "harness-tasks-fulfill"
	settledAt := testNow
	ttl := int64(5000)
	pid := "w1"

	// Build the promise.create action embedded in task.create
	promiseCreateAction := buildActionReq("promise.create", PromiseCreateData{
		ID:        "tf",
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: ptr64(testTimeoutAt),
	})

	// Step 1: task.create
	resp := sendRequest(t, nc, origin, "task.create", TaskCreateData{
		PID:    "w1",
		TTL:    5000,
		Action: promiseCreateAction,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step1 status: got %d", resp.Head.Status)
	}
	wantTask := Task{ID: "tf", State: "acquired", Version: 1, Resumes: []string{}, TTL: &ttl, PID: &pid}
	wantPromise := Promise{
		ID: "tf", State: "pending", Param: Value{}, Value: Value{},
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: testTimeoutAt, CreatedAt: testNow,
	}
	assertData(t, resp, taskWithPreload{Task: &wantTask, Promise: &wantPromise, Preload: []*Promise{}})

	// Step 2: task.get
	resp = sendRequest(t, nc, origin, "task.get", TaskGetData{ID: "tf"})
	if resp.Head.Status != 200 {
		t.Fatalf("step2 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, taskData{Task: &wantTask})

	// Step 3: task.heartbeat
	resp = sendRequest(t, nc, origin, "task.heartbeat", TaskHeartbeatData{
		PID:   "w1",
		Tasks: []HeartbeatItem{{ID: "tf", Version: 1}},
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step3 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, struct{}{})

	// Step 4: task.fence with promise.create(id=tf/child)
	childAction := buildActionReq("promise.create", PromiseCreateData{
		ID:        "tf/child",
		TimeoutAt: ptr64(testTimeoutAt),
		Tags:      map[string]string{},
	})
	resp = sendRequest(t, nc, origin, "task.fence", TaskFenceData{
		ID:      "tf",
		Version: ptrInt(1),
		Action:  childAction,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step4 status: got %d", resp.Head.Status)
	}
	wantChild := Promise{
		ID: "tf/child", State: "pending", Param: Value{}, Value: Value{},
		Tags: map[string]string{}, TimeoutAt: testTimeoutAt, CreatedAt: testNow,
	}
	assertData(t, resp, fenceResData{
		Action: innerActionRes{
			Kind: "promise.create",
			Head: ResponseHead{CorrID: "test-corr", Status: 200, Version: Version},
			Data: promiseData{Promise: &wantChild},
		},
		Preload: []*Promise{},
	})

	// Step 5: task.fulfill with promise.settle(id=tf, state=resolved)
	settleAction := buildActionReq("promise.settle", PromiseSettleData{
		ID:    "tf",
		State: "resolved",
	})
	resp = sendRequest(t, nc, origin, "task.fulfill", TaskFulfillData{
		ID:      "tf",
		Version: ptrInt(1),
		Action:  settleAction,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step5 status: got %d", resp.Head.Status)
	}
	wantPromise.State = "resolved"
	wantPromise.SettledAt = &settledAt
	assertData(t, resp, promiseData{Promise: &wantPromise})
}

// ---- tasks: release/acquire ----

func testTasksAcquire(t *testing.T, nc *nats.Conn) {
	origin := "harness-tasks-acquire"
	settledAt := testNow
	ttl := int64(5000)
	pid2 := "w2"

	action := buildActionReq("promise.create", PromiseCreateData{
		ID:        "ta",
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: ptr64(testTimeoutAt),
	})

	// Step 1: task.create
	resp := sendRequest(t, nc, origin, "task.create", TaskCreateData{
		PID: "w1", TTL: 5000, Action: action,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step1 status: got %d", resp.Head.Status)
	}

	// Step 2: task.release
	resp = sendRequest(t, nc, origin, "task.release", TaskReleaseData{ID: "ta", Version: ptrInt(1)})
	if resp.Head.Status != 200 {
		t.Fatalf("step2 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, struct{}{})

	// Step 3: task.acquire
	resp = sendRequest(t, nc, origin, "task.acquire", TaskAcquireData{
		ID: "ta", Version: ptrInt(1), PID: "w2", TTL: 5000,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step3 status: got %d", resp.Head.Status)
	}
	wantTask := Task{ID: "ta", State: "acquired", Version: 2, Resumes: []string{}, TTL: &ttl, PID: &pid2}
	wantPromise := Promise{
		ID: "ta", State: "pending", Param: Value{}, Value: Value{},
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: testTimeoutAt, CreatedAt: testNow,
	}
	assertData(t, resp, taskWithPreload{Task: &wantTask, Promise: &wantPromise, Preload: []*Promise{}})

	// Step 4: task.fulfill
	settleAction := buildActionReq("promise.settle", PromiseSettleData{
		ID: "ta", State: "resolved",
	})
	resp = sendRequest(t, nc, origin, "task.fulfill", TaskFulfillData{
		ID: "ta", Version: ptrInt(2), Action: settleAction,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step4 status: got %d", resp.Head.Status)
	}
	wantPromise.State = "resolved"
	wantPromise.SettledAt = &settledAt
	assertData(t, resp, promiseData{Promise: &wantPromise})
}

// ---- tasks: suspend/acquire ----

func testTasksSuspend(t *testing.T, nc *nats.Conn) {
	origin := "harness-tasks-suspend"
	settledAt := testNow
	ttl := int64(5000)
	pid := "w1"

	action := buildActionReq("promise.create", PromiseCreateData{
		ID:        "ts",
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: ptr64(testTimeoutAt),
	})

	// Step 1: task.create
	resp := sendRequest(t, nc, origin, "task.create", TaskCreateData{
		PID: "w1", TTL: 5000, Action: action,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step1 status: got %d", resp.Head.Status)
	}

	// Step 2: task.fence → create ts/child
	childAction := buildActionReq("promise.create", PromiseCreateData{
		ID: "ts/child", TimeoutAt: ptr64(testTimeoutAt), Tags: map[string]string{},
	})
	resp = sendRequest(t, nc, origin, "task.fence", TaskFenceData{
		ID: "ts", Version: ptrInt(1), Action: childAction,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step2 status: got %d", resp.Head.Status)
	}

	// Step 3: task.suspend awaiting ts/child
	cbAction := buildActionReq("promise.register_callback", PromiseRegisterCallbackData{
		Awaiter: "ts",
		Awaited: "ts/child",
	})
	resp = sendRequest(t, nc, origin, "task.suspend", TaskSuspendData{
		ID:      "ts",
		Version: ptrInt(1),
		Actions: []json.RawMessage{cbAction},
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step3 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, struct{}{})

	// Step 4: settle ts/child → fires EnqueueResume → ts back to pending
	resp = sendRequest(t, nc, origin, "promise.settle", PromiseSettleData{
		ID: "ts/child", State: "resolved",
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step4 status: got %d", resp.Head.Status)
	}
	wantChild := Promise{
		ID: "ts/child", State: "resolved", Param: Value{}, Value: Value{},
		Tags: map[string]string{}, TimeoutAt: testTimeoutAt, CreatedAt: testNow,
		SettledAt: &settledAt,
	}
	assertData(t, resp, promiseData{Promise: &wantChild})

	// Step 5: task.acquire ts (version unchanged after resume, acquire increments it)
	resp = sendRequest(t, nc, origin, "task.acquire", TaskAcquireData{
		ID: "ts", Version: ptrInt(1), PID: "w1", TTL: 5000,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step5 status: got %d", resp.Head.Status)
	}
	wantTask := Task{ID: "ts", State: "acquired", Version: 2, Resumes: []string{}, TTL: &ttl, PID: &pid}
	wantPromise := Promise{
		ID: "ts", State: "pending", Param: Value{}, Value: Value{},
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: testTimeoutAt, CreatedAt: testNow,
	}
	assertData(t, resp, taskWithPreload{Task: &wantTask, Promise: &wantPromise, Preload: []*Promise{}})

	// Step 6: task.fulfill
	settleAction := buildActionReq("promise.settle", PromiseSettleData{
		ID: "ts", State: "resolved",
	})
	resp = sendRequest(t, nc, origin, "task.fulfill", TaskFulfillData{
		ID: "ts", Version: ptrInt(2), Action: settleAction,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step6 status: got %d", resp.Head.Status)
	}
	wantPromise.State = "resolved"
	wantPromise.SettledAt = &settledAt
	assertData(t, resp, promiseData{Promise: &wantPromise})
}

// ---- tasks: halt/continue ----

func testTasksHalt(t *testing.T, nc *nats.Conn) {
	origin := "harness-tasks-halt"
	settledAt := testNow
	ttl := int64(5000)
	pid := "w1"

	action := buildActionReq("promise.create", PromiseCreateData{
		ID:        "th",
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: ptr64(testTimeoutAt),
	})

	// Step 1: task.create
	resp := sendRequest(t, nc, origin, "task.create", TaskCreateData{
		PID: "w1", TTL: 5000, Action: action,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step1 status: got %d", resp.Head.Status)
	}

	// Step 2: task.halt
	resp = sendRequest(t, nc, origin, "task.halt", TaskHaltData{ID: "th"})
	if resp.Head.Status != 200 {
		t.Fatalf("step2 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, struct{}{})

	// Step 3: task.continue
	resp = sendRequest(t, nc, origin, "task.continue", TaskContinueData{ID: "th"})
	if resp.Head.Status != 200 {
		t.Fatalf("step3 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, struct{}{})

	// Step 4: task.acquire (version unchanged after halt→continue, acquire increments it)
	resp = sendRequest(t, nc, origin, "task.acquire", TaskAcquireData{
		ID: "th", Version: ptrInt(1), PID: "w1", TTL: 5000,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step4 status: got %d", resp.Head.Status)
	}
	wantTask := Task{ID: "th", State: "acquired", Version: 2, Resumes: []string{}, TTL: &ttl, PID: &pid}
	wantPromise := Promise{
		ID: "th", State: "pending", Param: Value{}, Value: Value{},
		Tags:      map[string]string{"resonate:target": "some.subject"},
		TimeoutAt: testTimeoutAt, CreatedAt: testNow,
	}
	assertData(t, resp, taskWithPreload{Task: &wantTask, Promise: &wantPromise, Preload: []*Promise{}})

	// Step 5: task.fulfill
	settleAction := buildActionReq("promise.settle", PromiseSettleData{
		ID: "th", State: "resolved",
	})
	resp = sendRequest(t, nc, origin, "task.fulfill", TaskFulfillData{
		ID: "th", Version: ptrInt(2), Action: settleAction,
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step5 status: got %d", resp.Head.Status)
	}
	wantPromise.State = "resolved"
	wantPromise.SettledAt = &settledAt
	assertData(t, resp, promiseData{Promise: &wantPromise})
}

// ---- schedules ----

func testSchedules(t *testing.T, nc *nats.Conn) {
	origin := "harness-schedules"

	// Step 1: schedule.create
	resp := sendRequest(t, nc, origin, "schedule.create", ScheduleCreateData{
		ID:             "sched/a",
		Cron:           "0 * * * *",
		PromiseID:      "sched/{{.id}}",
		PromiseTimeout: ptr64(60000),
		PromiseTags:    map[string]string{},
	})
	if resp.Head.Status != 200 {
		t.Fatalf("step1 status: got %d", resp.Head.Status)
	}
	wantSched := Schedule{
		ID:             "sched/a",
		Cron:           "0 * * * *",
		PromiseID:      "sched/{{.id}}",
		PromiseTimeout: 60000,
		PromiseParam:   Value{},
		PromiseTags:    map[string]string{},
		CreatedAt:      testNow,
		NextRunAt:      testTimeoutAt, // testNow is exactly on an hour boundary; cron.Next returns the following hour
	}
	assertData(t, resp, scheduleData{Schedule: &wantSched})

	// Step 2: schedule.get
	resp = sendRequest(t, nc, origin, "schedule.get", ScheduleGetData{ID: "sched/a"})
	if resp.Head.Status != 200 {
		t.Fatalf("step2 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, scheduleData{Schedule: &wantSched})

	// Step 3: schedule.delete
	resp = sendRequest(t, nc, origin, "schedule.delete", ScheduleDeleteData{ID: "sched/a"})
	if resp.Head.Status != 200 {
		t.Fatalf("step3 status: got %d", resp.Head.Status)
	}
	assertData(t, resp, struct{}{})

	// Step 4: schedule.get → 404
	resp = sendRequest(t, nc, origin, "schedule.get", ScheduleGetData{ID: "sched/a"})
	if resp.Head.Status != 404 {
		t.Fatalf("step4 status: got %d, want 404", resp.Head.Status)
	}
}

// ---- stubs ----

func testStubs(t *testing.T, nc *nats.Conn) {
	origin := "harness-stubs"

	for _, kind := range []string{"promise.search", "task.search", "schedule.search"} {
		resp := sendRequest(t, nc, origin, kind, struct{}{})
		if resp.Head.Status != 400 {
			t.Errorf("%s: got status %d, want 400", kind, resp.Head.Status)
		}
	}
}

// ---- helpers ----

func ptr64(v int64) *int64 { return &v }
func ptrInt(v int) *int    { return &v }

// buildActionReq serializes a nested request (used for task action fields).
func buildActionReq(kind string, data any) json.RawMessage {
	inner := struct {
		Kind string      `json:"kind"`
		Head RequestHead `json:"head"`
		Data any         `json:"data"`
	}{
		Kind: kind,
		Head: RequestHead{CorrID: "action-corr", Version: Version},
		Data: data,
	}
	b, _ := json.Marshal(inner)
	return b
}
