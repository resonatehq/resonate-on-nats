package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

// Serve subscribes to the specified partitions and processes messages until ctx is cancelled.
// partitions is the total partition count (used for stream configuration); subscribe is the
// subset of partition indices this instance handles (all partitions when nil or empty).
// When debug is true, debug.* request kinds are enabled.
func Serve(ctx context.Context, nc *nats.Conn, js nats.JetStreamContext, partitions int, subscribe []int, authToken string, debug bool) error {
	if len(subscribe) == 0 {
		subscribe = make([]int, partitions)
		for i := range subscribe {
			subscribe[i] = i
		}
	}

	kv, err := EnsureKV(js)
	if err != nil {
		return fmt.Errorf("ensure kv: %w", err)
	}

	subs, err := Subscribe(js, subscribe)
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	var debugMode atomic.Bool

	if debug {
		watcher, err := kv.Watch(DebugKey)
		if err != nil {
			return fmt.Errorf("kv watch: %w", err)
		}
		go func() {
			defer watcher.Stop() //nolint
			for {
				select {
				case <-ctx.Done():
					return
				case entry, ok := <-watcher.Updates():
					if !ok {
						return
					}
					if entry == nil {
						continue
					}
					active := entry.Operation() != nats.KeyValueDelete && entry.Operation() != nats.KeyValuePurge
					debugMode.Store(active)
					if !active {
						flushAllOutboxes(nc, js, kv)
					}
				}
			}
		}()
	}

	var wg sync.WaitGroup
	for _, sub := range subs {
		wg.Add(1)
		go func(sub *nats.Subscription) {
			defer wg.Done()
			cache := make(map[string]*cacheEntry)
			for {
				msgs, err := sub.Fetch(1, nats.MaxWait(time.Second))
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					continue
				}
				for _, msg := range msgs {
					processMessage(nc, js, kv, cache, authToken, debug, &debugMode, msg)
				}
			}
		}(sub)
	}

	<-ctx.Done()
	wg.Wait()
	return nil
}

func processMessage(nc *nats.Conn, js nats.JetStreamContext, kv nats.KeyValue, cache map[string]*cacheEntry, authToken string, debug bool, debugMode *atomic.Bool, msg *nats.Msg) {
	slog.Debug("message received", "body", string(msg.Data))

	replyTo := msg.Header.Get("Resonate-Reply-To")
	if replyTo == "" {
		msg.Term()
		return
	}

	var req RawRequest
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		if err := nc.Publish(replyTo, Response(req.Kind, req.Head.CorrID, 400, "bad request")); err != nil {
			slog.Error("publish", "err", err)
		}
		msg.Term()
		return
	}

	origin := req.Head.Origin
	if origin == "" {
		if err := nc.Publish(replyTo, Response(req.Kind, req.Head.CorrID, 400, "bad request")); err != nil {
			slog.Error("publish", "err", err)
		}
		msg.Term()
		return
	}

	if req.Head.CorrID == "" || req.Head.Version == "" {
		if err := nc.Publish(replyTo, Response(req.Kind, req.Head.CorrID, 400, "bad request")); err != nil {
			slog.Error("publish", "err", err)
		}
		msg.Term()
		return
	}

	if strings.ContainsRune(origin, 0) || len(origin) > 4096 {
		if err := nc.Publish(replyTo, Response(req.Kind, req.Head.CorrID, 400, "bad request")); err != nil {
			slog.Error("publish", "err", err)
		}
		msg.Term()
		return
	}

	if authToken != "" && req.Head.Auth != authToken {
		if err := nc.Publish(replyTo, Response(req.Kind, req.Head.CorrID, 401, "unauthorized")); err != nil {
			slog.Error("publish", "err", err)
		}
		msg.Ack()
		return
	}

	var now int64
	if req.Head.DebugTime != nil {
		now = *req.Head.DebugTime
	} else {
		now = time.Now().UnixMilli()
	}

	// --- retry loop (CAS conflicts only) ---
	var state *OriginState
	var revision uint64
	var resp []byte

	const maxRetries = 5
	for range maxRetries {
		var err error
		state, revision, err = LoadState(kv, cache, origin)
		if err != nil {
			msg.Nak()
			return
		}

		resp = Dispatch(state, &req, msg.Header, js, kv, now, debug)

		revision, err = SaveState(kv, cache, origin, state, revision)
		if errors.Is(err, ErrCASConflict) {
			delete(cache, origin)
			continue
		}
		if err != nil {
			msg.Nak()
			return
		}
		break
	}
	if state == nil {
		msg.Nak()
		return
	}

	// --- outbox flush (outside retry loop) ---
	if !debugMode.Load() {
		if err := publishMessages(nc, js, state.Messages); err != nil {
			slog.Error("publishMessages", "err", err)
			msg.Nak()
			return
		}
		if err := publishTimeouts(js, state.Timeouts); err != nil {
			slog.Error("publishTimeouts", "err", err)
			msg.Nak()
			return
		}
		state.Messages = []OutgoingMessage{}
		state.Timeouts = []OutgoingTimeout{}
		var err error
		revision, err = SaveState(kv, cache, origin, state, revision)
		if err != nil {
			slog.Error("SaveState (clear outbox)", "err", err)
			msg.Nak()
			return
		}
		_ = revision
	}

	// --- respond and ack ---
	if resp != nil && replyTo != "" {
		if err := nc.Publish(replyTo, resp); err != nil {
			slog.Error("publish", "err", err)
		}
	}
	msg.Ack()

	// Evict cache entry when root promise settles to bound memory.
	if p, ok := state.Promises[origin]; ok && p.IsSettled() {
		delete(cache, origin)
	}
}

// flushAllOutboxes sweeps every origin in the KV store and publishes any accumulated
// outbox messages. Called in the watcher goroutine when debug mode is deactivated.
func flushAllOutboxes(nc *nats.Conn, js nats.JetStreamContext, kv nats.KeyValue) {
	keys, err := kv.Keys()
	if err != nil {
		slog.Error("flushAllOutboxes: kv keys", "err", err)
		return
	}
	for _, key := range keys {
		if key == DebugKey {
			continue
		}
		entry, err := kv.Get(key)
		if err != nil {
			slog.Error("flushAllOutboxes: kv get", "key", key, "err", err)
			continue
		}
		var state OriginState
		if err := json.Unmarshal(entry.Value(), &state); err != nil {
			slog.Error("flushAllOutboxes: unmarshal", "key", key, "err", err)
			continue
		}
		initOriginState(&state)
		origin := state.Origin
		if len(state.Messages) == 0 && len(state.Timeouts) == 0 {
			continue
		}
		if err := publishMessages(nc, js, state.Messages); err != nil {
			slog.Error("flushAllOutboxes: publishMessages", "origin", origin, "err", err)
			continue
		}
		if err := publishTimeouts(js, state.Timeouts); err != nil {
			slog.Error("flushAllOutboxes: publishTimeouts", "origin", origin, "err", err)
			continue
		}
		state.Messages = []OutgoingMessage{}
		state.Timeouts = []OutgoingTimeout{}
		tmpCache := make(map[string]*cacheEntry)
		if _, err := SaveState(kv, tmpCache, origin, &state, entry.Revision()); err != nil {
			slog.Error("flushAllOutboxes: SaveState", "origin", origin, "err", err)
		}
	}
}

// publishMessages publishes each message to its target NATS subject.
// If m.Confirm is true, js.PublishMsg is used and blocks until a PubAck is received;
// otherwise nc.PublishMsg is used (fire-and-forget).
func publishMessages(nc *nats.Conn, js nats.JetStreamContext, msgs []OutgoingMessage) error {
	for _, m := range msgs {
		u, err := url.Parse(m.Address)
		if err != nil || u.Scheme != "nats" || u.Host == "" {
			slog.Error("publishMessages: invalid address, skipping", "address", m.Address)
			continue
		}
		subject := u.Host + u.Path
		natsMsg := nats.NewMsg(subject)
		for k, v := range m.Headers {
			natsMsg.Header.Set(k, v)
		}
		natsMsg.Data = m.Message
		if m.Confirm {
			if _, err := js.PublishMsg(natsMsg); err != nil {
				return err
			}
		} else {
			if err := nc.PublishMsg(natsMsg); err != nil {
				return err
			}
		}
	}
	return nil
}

// publishTimeouts flushes JetStream scheduled messages.
// "publish" entries register or replace a schedule in the stream.
// "purge" entries cancel a scheduled message by removing it from the stream.
func publishTimeouts(js nats.JetStreamContext, timeouts []OutgoingTimeout) error {
	for _, t := range timeouts {
		switch t.Op {
		case "publish":
			natsMsg := nats.NewMsg(t.Subject)
			natsMsg.Header.Set("Nats-Schedule", t.ScheduleAt)
			natsMsg.Header.Set("Nats-Schedule-Target", t.Target)
			for k, v := range t.Headers {
				natsMsg.Header.Set(k, v)
			}
			natsMsg.Data = t.Message
			if _, err := js.PublishMsg(natsMsg); err != nil {
				return err
			}
		case "purge":
			if err := js.PurgeStream(StreamName, &nats.StreamPurgeRequest{Subject: t.Subject}); err != nil {
				slog.Error("publishTimeouts: purge", "subject", t.Subject, "err", err)
			}
		}
	}
	return nil
}
