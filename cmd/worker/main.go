package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	kafkaadapter "github.com/erys07/kafka-go-scalable-worker/internal/adapters/kafka"
	"github.com/erys07/kafka-go-scalable-worker/internal/application"
	"github.com/erys07/kafka-go-scalable-worker/internal/domain"
	"github.com/segmentio/kafka-go"
)

type WorkerConfig struct {
	Brokers        []string
	Topic          string
	GroupID        string
	MinBytes       int
	MaxBytes       int
	Workers        int
	Buffer         int
	ProcessTimeout time.Duration
}

func loadDefaultConfig() WorkerConfig {
	return WorkerConfig{
		Brokers:        []string{"localhost:9092"},
		Topic:          "events",
		GroupID:        "worker-1m",
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		ProcessTimeout: 3 * time.Second,
		Workers:        10,
		Buffer:         1000,
	}
}

type SimplerProcessor struct {
}

func (p SimplerProcessor) ProcessEvent(ctx context.Context, msg domain.Message) error {
	log.Printf("processing topic: %s, partition: %d, offset: %d", msg.Topic, msg.Partition, msg.Offset)
	return nil
}

func main() {
	cfg := loadDefaultConfig()
	runtime.GOMAXPROCS(runtime.NumCPU())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       cfg.MinBytes,
		MaxBytes:       cfg.MaxBytes,
		CommitInterval: 0,
	})

	defer func() { _ = r.Close() }()

	jobs := make(chan kafka.Message, cfg.Buffer)
	commits := make(chan kafka.Message, cfg.Buffer)

	go func() {
		defer close(jobs)

		for {
			m, err := r.FetchMessage(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					log.Printf("fetch message context canceled")
					return
				}

				if errors.Is(err, context.DeadlineExceeded) {
					log.Printf("fetch message context deadline exceeded")
					continue
				}
				log.Printf("fetch message error: %v", err)
				continue
			}

			select {
			case jobs <- m:
			case <-ctx.Done():
				return
			}
		}
	}()

	go func() {
		batch := make([]kafka.Message, 0, 100)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case m, ok := <-commits:
				if !ok {
					if len(batch) > 0 {
						cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
						_ = r.CommitMessages(cctx, batch...)
						cancel()
					}
					return
				}
				batch = append(batch, m)
				if len(batch) >= 100 {
					cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					_ = r.CommitMessages(cctx, batch...)
					cancel()
					batch = batch[:0]
				}
			case <-ticker.C:
				if len(batch) > 0 {
					cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					_ = r.CommitMessages(cctx, batch...)
					cancel()
					batch = batch[:0]
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	var wg sync.WaitGroup
	wg.Add(cfg.Workers)

	processor := SimplerProcessor{}
	uc := application.ProcessEvent{Processor: processor}

	for i := 0; i < cfg.Workers; i++ {
		go func() {
			defer wg.Done()
			for m := range jobs {
				pctx, cancel := context.WithTimeout(ctx, cfg.ProcessTimeout)

				dmsg := kafkaadapter.ToDomain(m)

				err := uc.Execute(pctx, dmsg)
				cancel()

				if err != nil {
					log.Printf("execute process event error: %v", err)
					continue
				}

				select {
				case commits <- m:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	<-ctx.Done()
	close(commits)
	wg.Wait()
	log.Printf("worker shutting down")
}
