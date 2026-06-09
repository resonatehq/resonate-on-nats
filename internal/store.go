package internal

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

// kvKey encodes an arbitrary origin string to a NATS KV-safe key.
// NATS KV keys must match [-/_=\.a-zA-Z0-9]+; origins may contain unicode.
// Keys are opaque: the origin is persisted inside every value (state.Origin),
// so nothing ever decodes a key back to an origin.
func kvKey(origin string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(origin))
}

// storedPromise is the KV-persisted form of a promise.
type storedPromise struct {
	ID        string            `json:"id"`
	State     string            `json:"state"`
	Param     Value             `json:"param"`
	Value     Value             `json:"value"`
	Tags      map[string]string `json:"tags"`
	TimeoutAt int64             `json:"timeoutAt"`
	CreatedAt int64             `json:"createdAt"`
	SettledAt *int64            `json:"settledAt,omitempty"`
}

func (sp *storedPromise) IsPending() bool { return sp.State == "pending" }
func (sp *storedPromise) IsSettled() bool { return sp.State != "pending" }
func (sp *storedPromise) HasTarget() bool {
	return sp.Tags != nil && sp.Tags["resonate:target"] != ""
}
func (sp *storedPromise) IsTimer() bool {
	return sp.Tags != nil && sp.Tags["resonate:timer"] == "true"
}

func (sp *storedPromise) toPromise() *Promise {
	return &Promise{
		ID:        sp.ID,
		State:     sp.State,
		Param:     sp.Param,
		Value:     sp.Value,
		Tags:      sp.Tags,
		TimeoutAt: sp.TimeoutAt,
		CreatedAt: sp.CreatedAt,
		SettledAt: sp.SettledAt,
	}
}

// storedTask is the KV-persisted form of a task. TimeoutAt is serialized here
// so timeouts survive KV round-trips; it is absent from the public Task type
// and therefore absent from API responses.
type storedTask struct {
	ID        string   `json:"id"`
	State     string   `json:"state"`
	Version   int      `json:"version"`
	Resumes   []string `json:"resumes"`
	TTL       *int64   `json:"ttl,omitempty"`
	PID       *string  `json:"pid,omitempty"`
	TimeoutAt *int64   `json:"timeoutAt,omitempty"`
}

func (st *storedTask) toTask() *Task {
	return &Task{
		ID:      st.ID,
		State:   st.State,
		Version: st.Version,
		Resumes: st.Resumes,
		TTL:     st.TTL,
		PID:     st.PID,
	}
}

// storedSchedule is the KV-persisted form of a schedule.
type storedSchedule struct {
	ID             string            `json:"id"`
	Cron           string            `json:"cron"`
	PromiseID      string            `json:"promiseId"`
	PromiseTimeout int64             `json:"promiseTimeout"`
	PromiseParam   Value             `json:"promiseParam"`
	PromiseTags    map[string]string `json:"promiseTags"`
	CreatedAt      int64             `json:"createdAt"`
	NextRunAt      int64             `json:"nextRunAt"`
	LastRunAt      *int64            `json:"lastRunAt,omitempty"`
	Token          string            `json:"token"` // guards against delete+recreate races
}

func (ss *storedSchedule) toSchedule() *Schedule {
	return &Schedule{
		ID:             ss.ID,
		Cron:           ss.Cron,
		PromiseID:      ss.PromiseID,
		PromiseTimeout: ss.PromiseTimeout,
		PromiseParam:   ss.PromiseParam,
		PromiseTags:    ss.PromiseTags,
		CreatedAt:      ss.CreatedAt,
		NextRunAt:      ss.NextRunAt,
		LastRunAt:      ss.LastRunAt,
	}
}

type OriginState struct {
	Origin    string                     `json:"origin"`
	Promises  map[string]*storedPromise  `json:"promises"`
	Tasks     map[string]*storedTask     `json:"tasks"`
	Schedules map[string]*storedSchedule `json:"schedules"`
	Callbacks map[string][]string        `json:"callbacks"` // promise ID → awaiter promise IDs
	Listeners map[string][]string        `json:"listeners"` // promise ID → listener addresses
	Messages  []OutgoingMessage          `json:"messages"`  // outgoing NATS messages (execute, unblock, schedule-fire)
	Timeouts  []OutgoingTimeout          `json:"timeouts"`  // outgoing JetStream scheduled messages
}

func newOriginState(origin string) *OriginState {
	return &OriginState{
		Origin:    origin,
		Promises:  make(map[string]*storedPromise),
		Tasks:     make(map[string]*storedTask),
		Schedules: make(map[string]*storedSchedule),
		Callbacks: make(map[string][]string),
		Listeners: make(map[string][]string),
		Messages:  []OutgoingMessage{},
		Timeouts:  []OutgoingTimeout{},
	}
}

type cacheEntry struct {
	state    *OriginState
	revision uint64
}

var ErrCASConflict = errors.New("cas conflict")

// LoadState returns the origin's state and KV revision, from cache when present.
// A missing key yields a fresh empty state at revision 0.
func LoadState(kv jetstream.KeyValue, cache map[string]*cacheEntry, origin string) (*OriginState, uint64, error) {
	if e, ok := cache[origin]; ok {
		return e.state, e.revision, nil
	}

	entry, err := kv.Get(context.Background(), kvKey(origin))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		state := newOriginState(origin)
		cache[origin] = &cacheEntry{state: state, revision: 0}
		return state, 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("kv get: %w", err)
	}

	var state OriginState
	if err := json.Unmarshal(entry.Value(), &state); err != nil {
		return nil, 0, fmt.Errorf("unmarshal: %w", err)
	}
	if state.Promises == nil {
		state.Promises = make(map[string]*storedPromise)
	}
	if state.Tasks == nil {
		state.Tasks = make(map[string]*storedTask)
	}
	if state.Schedules == nil {
		state.Schedules = make(map[string]*storedSchedule)
	}
	if state.Callbacks == nil {
		state.Callbacks = make(map[string][]string)
	}
	if state.Listeners == nil {
		state.Listeners = make(map[string][]string)
	}
	if state.Messages == nil {
		state.Messages = []OutgoingMessage{}
	}
	if state.Timeouts == nil {
		state.Timeouts = []OutgoingTimeout{}
	}

	state.Origin = origin
	rev := entry.Revision()
	cache[origin] = &cacheEntry{state: &state, revision: rev}
	return &state, rev, nil
}

// SaveState persists the origin's state with a CAS write against revision (a create
// when revision is 0) and updates the cache. Returns ErrCASConflict on a lost race.
func SaveState(kv jetstream.KeyValue, cache map[string]*cacheEntry, origin string, state *OriginState, revision uint64) (uint64, error) {
	data, err := json.Marshal(state)
	if err != nil {
		return 0, fmt.Errorf("marshal: %w", err)
	}

	ctx := context.Background()
	var newRev uint64
	if revision == 0 {
		newRev, err = kv.Create(ctx, kvKey(origin), data)
	} else {
		newRev, err = kv.Update(ctx, kvKey(origin), data, revision)
	}
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyExists) {
			return 0, ErrCASConflict
		}
		return 0, fmt.Errorf("kv write: %w", err)
	}

	cache[origin] = &cacheEntry{state: state, revision: newRev}
	return newRev, nil
}
