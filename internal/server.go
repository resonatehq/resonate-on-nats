package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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
		watcher, err := kv.Watch(DebugOrigin)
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
					debugMode.Store(entry.Operation() != nats.KeyValueDelete && entry.Operation() != nats.KeyValuePurge)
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
					processMessage(nc, kv, cache, authToken, debug, &debugMode, msg)
				}
			}
		}(sub)
	}

	<-ctx.Done()
	wg.Wait()
	return nil
}

func processMessage(nc *nats.Conn, kv nats.KeyValue, cache map[string]*cacheEntry, authToken string, debug bool, debugMode *atomic.Bool, msg *nats.Msg) {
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

	const maxRetries = 5
	for range maxRetries {
		state, revision, err := LoadState(kv, cache, origin)
		if err != nil {
			msg.Nak()
			return
		}

		resp := Dispatch(state, &req, kv, now, debug)

		_, err = SaveState(kv, cache, origin, state, revision)
		if errors.Is(err, ErrCASConflict) {
			delete(cache, origin)
			continue
		}
		if err != nil {
			msg.Nak()
			return
		}

		if err := nc.Publish(replyTo, resp); err != nil {
			slog.Error("publish", "err", err)
		}
		msg.Ack()

		// Evict cache entry when root promise settles to bound memory.
		if p, ok := state.Promises[origin]; ok && p.IsSettled() {
			delete(cache, origin)
		}
		return
	}

	msg.Nak()
}
