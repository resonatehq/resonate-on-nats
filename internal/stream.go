package internal

import (
	"context"
	"encoding/base64"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	StreamName    = "RESONATE"
	SubjectPrefix = "resonate.requests"
	QueueGroup    = "resonate-consumers"
	KVBucket      = "RESONATE_STATE"
	DebugOrigin   = "_debug"
)

func EnsureStream(nc *nats.Conn, partitions int) error {
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}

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

// Subscribe creates one pull subscription per entry in partitions.
func Subscribe(js nats.JetStreamContext, partitions []int) ([]*nats.Subscription, error) {
	subs := make([]*nats.Subscription, len(partitions))
	for i, p := range partitions {
		subject := fmt.Sprintf("%s.%d", SubjectPrefix, p)
		consumer := fmt.Sprintf("resonate-consumer-%d", p)

		sub, err := js.PullSubscribe(subject, consumer,
			nats.MaxAckPending(1),
			nats.AckExplicit(),
			nats.DeliverAll(),
		)
		if err != nil {
			return nil, err
		}
		subs[i] = sub
	}
	return subs, nil
}

func PublishSubject(origin string) string {
	return fmt.Sprintf("%s.%s", SubjectPrefix, origin)
}

func EnsureKV(js nats.JetStreamContext) (nats.KeyValue, error) {
	kv, err := js.KeyValue(KVBucket)
	if err == nats.ErrBucketNotFound {
		return js.CreateKeyValue(&nats.KeyValueConfig{Bucket: KVBucket})
	}
	return kv, err
}

// ---- timeout subject helpers ----

func promiseTimeoutSubject(promiseID string) string {
	return "resonate.timeouts.promise." + base64.URLEncoding.EncodeToString([]byte(promiseID))
}

func taskTimeoutSubject(taskID string) string {
	return "resonate.timeouts.task." + base64.URLEncoding.EncodeToString([]byte(taskID))
}

func scheduleTimeoutSubject(scheduleID string) string {
	return "resonate.timeouts.schedule." + base64.URLEncoding.EncodeToString([]byte(scheduleID))
}
