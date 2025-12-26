package worker

import (
	"context"
	"time"

	"github.com/erys07/kafka-go-scalable-worker/internal/domain"
	"github.com/segmentio/kafka-go"
)

type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type Processor interface {
	ProcessEvent(ctx context.Context, msg domain.Message) error
}

type Config interface {
	GetWorkers() int
	GetBuffer() int
	GetProcessTimeout() time.Duration
}
