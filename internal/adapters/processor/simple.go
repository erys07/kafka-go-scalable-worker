package processor

import (
	"context"
	"log"

	"github.com/erys07/kafka-go-scalable-worker/internal/domain"
)

type SimpleProcessor struct{}

func NewSimpleProcessor() *SimpleProcessor {
	return &SimpleProcessor{}
}

func (p *SimpleProcessor) ProcessEvent(ctx context.Context, msg domain.Message) error {
	log.Printf("processing topic: %s, partition: %d, offset: %d", msg.Topic, msg.Partition, msg.Offset)
	return nil
}
