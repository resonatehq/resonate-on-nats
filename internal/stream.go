package internal

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	StreamName    = "RESONATE"
	SubjectPrefix = "resonate.requests"
	QueueGroup    = "resonate-consumers"
	KVBucket      = "RESONATE_STATE"
	// DebugKey is the KV key for the debug-mode flag, stored literally. It can
	// never collide with an origin key: unpadded base64 output lengths are
	// always ≡ 0, 2, or 3 (mod 4), and "debug" is 5 characters (5 mod 4 = 1).
	DebugKey = "debug"
)

// EnsureStream creates or updates the request stream, including the subject
// transform that partitions requests and the timeout subjects.
func EnsureStream(js jetstream.JetStream, partitions int) error {
	transform := fmt.Sprintf("%s.*", SubjectPrefix)
	destination := fmt.Sprintf("%s.{{partition(%d,1)}}", SubjectPrefix, partitions)

	cfg := jetstream.StreamConfig{
		Name:              StreamName,
		Subjects:          []string{transform, "resonate.timeouts.>"},
		AllowMsgSchedules: true,
		SubjectTransform: &jetstream.SubjectTransformConfig{
			Source:      transform,
			Destination: destination,
		},
	}

	if _, err := js.CreateOrUpdateStream(context.Background(), cfg); err != nil {
		return fmt.Errorf("create or update stream: %w", err)
	}
	return nil
}

// Subscribe creates one durable pull consumer per entry in partitions.
func Subscribe(js jetstream.JetStream, partitions []int) ([]jetstream.Consumer, error) {
	ctx := context.Background()
	consumers := make([]jetstream.Consumer, len(partitions))
	for i, p := range partitions {
		subject := fmt.Sprintf("%s.%d", SubjectPrefix, p)
		name := fmt.Sprintf("resonate-consumer-%d", p)

		cons, err := js.CreateOrUpdateConsumer(ctx, StreamName, jetstream.ConsumerConfig{
			Durable:       name,
			FilterSubject: subject,
			AckPolicy:     jetstream.AckExplicitPolicy,
			DeliverPolicy: jetstream.DeliverAllPolicy,
			MaxAckPending: 1,
		})
		if err != nil {
			return nil, err
		}
		consumers[i] = cons
	}
	return consumers, nil
}

// PublishSubject returns the request subject for an origin. The origin is
// base64-encoded so it forms a single valid subject token regardless of
// content (origins may contain '.', '/', unicode, etc.), and so all
// publishers hash the same origin to the same partition.
func PublishSubject(origin string) string {
	return SubjectPrefix + "." + base64.RawURLEncoding.EncodeToString([]byte(origin))
}

// PublishAddress returns the nats:// address form used by outbox messages.
func PublishAddress(origin string) string {
	return "nats://" + PublishSubject(origin)
}

// EnsureKV returns the state KV bucket, creating it if it does not exist.
func EnsureKV(js jetstream.JetStream) (jetstream.KeyValue, error) {
	ctx := context.Background()
	kv, err := js.KeyValue(ctx, KVBucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		return js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: KVBucket})
	}
	return kv, err
}

// ---- timeout subject helpers ----

func promiseTimeoutSubject(promiseID string) string {
	return "resonate.timeouts.promise." + base64.RawURLEncoding.EncodeToString([]byte(promiseID))
}

func taskTimeoutSubject(taskID string) string {
	return "resonate.timeouts.task." + base64.RawURLEncoding.EncodeToString([]byte(taskID))
}

func scheduleTimeoutSubject(scheduleID string) string {
	return "resonate.timeouts.schedule." + base64.RawURLEncoding.EncodeToString([]byte(scheduleID))
}
