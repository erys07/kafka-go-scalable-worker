package worker

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	kafkaadapter "github.com/erys07/kafka-go-scalable-worker/internal/adapters/kafka"
	"github.com/segmentio/kafka-go"
)

type Worker struct {
	reader    Reader
	processor Processor
	config    Config
}

func New(cfg Config, reader Reader, processor Processor) *Worker {
	return &Worker{
		reader:    reader,
		processor: processor,
		config:    cfg,
	}
}

func (w *Worker) Start(ctx context.Context) error {
	jobs := make(chan kafka.Message, w.config.GetBuffer())
	commits := make(chan kafka.Message, w.config.GetBuffer())

	go w.startFetcher(ctx, jobs)

	go w.startCommitter(ctx, commits)

	var wg sync.WaitGroup
	wg.Add(w.config.GetWorkers())

	for i := 0; i < w.config.GetWorkers(); i++ {
		go w.startWorker(ctx, &wg, jobs, commits)
	}

	<-ctx.Done()
	log.Printf("shutdown signal received, closing commits channel")
	close(commits)
	wg.Wait()
	log.Printf("worker shutting down")

	return nil
}

func (w *Worker) startFetcher(ctx context.Context, jobs chan<- kafka.Message) {
	defer close(jobs)

	for {
		m, err := w.reader.FetchMessage(ctx)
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
}

func (w *Worker) startCommitter(ctx context.Context, commits <-chan kafka.Message) {
	batch := make([]kafka.Message, 0, 100)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case m, ok := <-commits:
			if !ok {
				if len(batch) > 0 {
					cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					_ = w.reader.CommitMessages(cctx, batch...)
					cancel()
				}
				return
			}
			batch = append(batch, m)
			if len(batch) >= 100 {
				cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_ = w.reader.CommitMessages(cctx, batch...)
				cancel()
				batch = batch[:0]
			}
		case <-ticker.C:
			if len(batch) > 0 {
				cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_ = w.reader.CommitMessages(cctx, batch...)
				cancel()
				batch = batch[:0]
			}
		case <-ctx.Done():
			return
		}
	}
}

func (w *Worker) startWorker(ctx context.Context, wg *sync.WaitGroup, jobs <-chan kafka.Message, commits chan<- kafka.Message) {
	defer wg.Done()

	for m := range jobs {
		pctx, cancel := context.WithTimeout(ctx, w.config.GetProcessTimeout())

		dmsg := kafkaadapter.ToDomain(m)

		err := w.processor.ProcessEvent(pctx, dmsg)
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
}
