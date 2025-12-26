package kafka

import (
	"github.com/erys07/kafka-go-scalable-worker/internal/domain"
	"github.com/segmentio/kafka-go"
)

func ToDomain(m kafka.Message) domain.Message {
	h := make(map[string]string, len(m.Headers))
	for _, kv := range m.Headers {
		h[kv.Key] = string(kv.Value)
	}

	return domain.Message{
		Key:       m.Key,
		Value:     m.Value,
		Header:    h,
		Topic:     m.Topic,
		Partition: m.Partition,
		Offset:    m.Offset,
	}
}
