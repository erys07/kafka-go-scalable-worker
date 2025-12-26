package kafka

import (
	"context"

	"github.com/segmentio/kafka-go"
)

type ReaderAdapter struct {
	reader *kafka.Reader
}

func NewReaderAdapter(reader *kafka.Reader) *ReaderAdapter {
	return &ReaderAdapter{
		reader: reader,
	}
}

func (r *ReaderAdapter) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return r.reader.FetchMessage(ctx)
}

func (r *ReaderAdapter) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return r.reader.CommitMessages(ctx, msgs...)
}

func (r *ReaderAdapter) Close() error {
	return r.reader.Close()
}
