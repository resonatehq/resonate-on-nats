package internal

import (
	"fmt"

	"github.com/nats-io/nats.go"
)

const (
	StreamName    = "RESONATE"
	SubjectPrefix = "resonate.requests"
	QueueGroup    = "resonate-consumers"
	KVBucket      = "RESONATE_STATE"
	DebugOrigin   = "_debug"
)

func EnsureStream(js nats.JetStreamContext, partitions int) error {
	transform := fmt.Sprintf("%s.*", SubjectPrefix)
	destination := fmt.Sprintf("%s.{{partition(%d,1)}}", SubjectPrefix, partitions)

	cfg := &nats.StreamConfig{
		Name:     StreamName,
		Subjects: []string{transform},
		SubjectTransform: &nats.SubjectTransformConfig{
			Source:      transform,
			Destination: destination,
		},
	}

	_, err := js.StreamInfo(StreamName)
	if err == nats.ErrStreamNotFound {
		_, err = js.AddStream(cfg)
		return err
	}
	if err != nil {
		return err
	}

	_, err = js.UpdateStream(cfg)
	return err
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
