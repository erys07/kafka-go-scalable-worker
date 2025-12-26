package application

import (
	"context"

	"github.com/erys07/kafka-go-scalable-worker/internal/domain"
)

type Processor interface {
	ProcessEvent(ctx context.Context, msg domain.Message) error
}

type ProcessEvent struct {
	Processor Processor
}

func (uc ProcessEvent) Execute(ctx context.Context, msg domain.Message) error {
	return uc.Processor.ProcessEvent(ctx, msg)
}
