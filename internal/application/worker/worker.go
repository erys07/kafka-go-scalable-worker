package worker

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	kafkaadapter "github.com/erys07/kafka-go-scalable-worker/internal/adapters/kafka"
	"github.com/segmentio/kafka-go"
)

type Worker struct {
	reader    Reader
	processor Processor
	config    Config

	processedCount int64
	errorCount     int64
	startTime      time.Time
}

func New(cfg Config, reader Reader, processor Processor) *Worker {
	return &Worker{
		reader:    reader,
		processor: processor,
		config:    cfg,
		startTime: time.Now(),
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

	w.logFinalStats()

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

func (w *Worker) logFinalStats() {
	processed := atomic.LoadInt64(&w.processedCount)
	errors := atomic.LoadInt64(&w.errorCount)
	elapsed := time.Since(w.startTime)

	if processed > 0 {
		throughput := float64(processed) / elapsed.Seconds()
		log.Printf("")
		log.Printf("═══════════════════════════════════════════════════════")
		log.Printf("📊 FINAL STATISTICS")
		log.Printf("═══════════════════════════════════════════════════════")
		log.Printf("✅ Messages processed: %d", processed)
		log.Printf("❌ Errors: %d", errors)
		log.Printf("⏱️  Total time: %v", elapsed.Round(time.Millisecond))
		log.Printf("🚀 Throughput: %.2f msg/s", throughput)
		log.Printf("🎯 Target: 16,667 msg/s (1M/min)")

		if throughput >= 16667 {
			log.Printf("✅ SUCCESS: Target achieved!")
		} else {
			log.Printf("⚠️  Below target: %.2f%% of target", (throughput/16667)*100)
		}
		log.Printf("═══════════════════════════════════════════════════════")
		log.Printf("")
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
			atomic.AddInt64(&w.errorCount, 1)
			log.Printf("process message error: %v", err)
			continue
		}

		atomic.AddInt64(&w.processedCount, 1)

		select {
		case commits <- m:
		case <-ctx.Done():
			return
		}
	}
}
