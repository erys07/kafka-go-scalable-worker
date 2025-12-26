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

func processMessage(ctx context.Context, m *kafka.Message) error {
	_ = m.Key
	_ = m.Value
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
		for m := range commits {
			cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_ = r.CommitMessages(cctx, m)
			cancel()
		}
	}()

	var wg sync.WaitGroup
	wg.Add(cfg.Workers)

	for i := 0; i < cfg.Workers; i++ {
		go func() {
			defer wg.Done()
			for m := range jobs {
				pctx, cancel := context.WithTimeout(ctx, cfg.ProcessTimeout)
				err := processMessage(pctx, &m)
				cancel()

				if err != nil {
					log.Printf("process message error: %v", err)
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
