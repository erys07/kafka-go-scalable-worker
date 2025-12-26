package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	kafkaadapter "github.com/erys07/kafka-go-scalable-worker/internal/adapters/kafka"
	"github.com/erys07/kafka-go-scalable-worker/internal/adapters/processor"
	"github.com/erys07/kafka-go-scalable-worker/internal/application/worker"
	"github.com/erys07/kafka-go-scalable-worker/internal/config"
	"github.com/segmentio/kafka-go"
)

func main() {
	cfg := config.LoadDefault()
	runtime.GOMAXPROCS(runtime.NumCPU())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Create Kafka reader
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       cfg.MinBytes,
		MaxBytes:       cfg.MaxBytes,
		CommitInterval: 0,
	})
	defer func() { _ = r.Close() }()

	// Create adapters
	readerAdapter := kafkaadapter.NewReaderAdapter(r)
	processorAdapter := processor.NewSimpleProcessor()

	// Create and start worker
	w := worker.New(cfg, readerAdapter, processorAdapter)

	log.Printf("worker up | topic=%s group=%s workers=%d", cfg.Topic, cfg.GroupID, cfg.Workers)

	if err := w.Start(ctx); err != nil {
		log.Printf("worker error: %v", err)
	}
}
