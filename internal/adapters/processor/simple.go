package processor

import (
	"context"

	"github.com/erys07/kafka-go-scalable-worker/internal/domain"
)

type SimpleProcessor struct{}

func NewSimpleProcessor() *SimpleProcessor {
	return &SimpleProcessor{}
}

func (p *SimpleProcessor) ProcessEvent(ctx context.Context, msg domain.Message) error {
	_ = msg
	return nil
}
