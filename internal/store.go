package internal

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
)

// kvKey encodes an arbitrary origin string to a NATS KV-safe key.
// NATS KV keys must match [-/_=\.a-zA-Z0-9]+; origins may contain unicode.
func kvKey(origin string) string {
	return base64.URLEncoding.EncodeToString([]byte(origin))
}

// kvDecodeKey decodes a KV key produced by kvKey back to the original origin.
// Returns the key unchanged if decoding fails (e.g. for DebugOrigin "_debug").
func kvDecodeKey(key string) string {
	b, err := base64.URLEncoding.DecodeString(key)
	if err != nil {
		return key
	}
	return string(b)
}

type OriginState struct {
	Promises      map[string]*Promise  `json:"promises"`
	Tasks         map[string]*Task     `json:"tasks"`
	Schedules     map[string]*Schedule `json:"schedules"`
	Callbacks     map[string][]string  `json:"callbacks"`     // promise ID → awaiter promise IDs
	Listeners     map[string][]string  `json:"listeners"`     // promise ID → listener addresses
	Leases        map[string]int64     `json:"leases"`        // task ID → lease expiry ms
	RetryTimeouts map[string]int64     `json:"retryTimeouts"` // task ID → retry expiry ms
	Messages      []OutgoingMessage    `json:"messages"`      // outgoing execute/unblock messages
}

func newOriginState() *OriginState {
	return &OriginState{
		Promises:      make(map[string]*Promise),
		Tasks:         make(map[string]*Task),
		Schedules:     make(map[string]*Schedule),
		Callbacks:     make(map[string][]string),
		Listeners:     make(map[string][]string),
		Leases:        make(map[string]int64),
		RetryTimeouts: make(map[string]int64),
		Messages:      []OutgoingMessage{},
	}
}

type cacheEntry struct {
	state    *OriginState
	revision uint64
}

var ErrCASConflict = errors.New("cas conflict")

func LoadState(kv nats.KeyValue, cache map[string]*cacheEntry, origin string) (*OriginState, uint64, error) {
	if e, ok := cache[origin]; ok {
		return e.state, e.revision, nil
	}

	entry, err := kv.Get(kvKey(origin))
	if errors.Is(err, nats.ErrKeyNotFound) {
		state := newOriginState()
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
		state.Promises = make(map[string]*Promise)
	}
	if state.Tasks == nil {
		state.Tasks = make(map[string]*Task)
	}
	if state.Schedules == nil {
		state.Schedules = make(map[string]*Schedule)
	}
	if state.Callbacks == nil {
		state.Callbacks = make(map[string][]string)
	}
	if state.Listeners == nil {
		state.Listeners = make(map[string][]string)
	}
	if state.Leases == nil {
		state.Leases = make(map[string]int64)
	}
	if state.RetryTimeouts == nil {
		state.RetryTimeouts = make(map[string]int64)
	}
	if state.Messages == nil {
		state.Messages = []OutgoingMessage{}
	}

	rev := entry.Revision()
	cache[origin] = &cacheEntry{state: &state, revision: rev}
	return &state, rev, nil
}

func SaveState(kv nats.KeyValue, cache map[string]*cacheEntry, origin string, state *OriginState, revision uint64) (uint64, error) {
	data, err := json.Marshal(state)
	if err != nil {
		return 0, fmt.Errorf("marshal: %w", err)
	}

	var newRev uint64
	if revision == 0 {
		newRev, err = kv.Create(kvKey(origin), data)
	} else {
		newRev, err = kv.Update(kvKey(origin), data, revision)
	}
	if err != nil {
		if errors.Is(err, nats.ErrKeyExists) {
			return 0, ErrCASConflict
		}
		return 0, fmt.Errorf("kv write: %w", err)
	}

	cache[origin] = &cacheEntry{state: state, revision: newRev}
	return newRev, nil
}
