package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	var (
		brokers   = flag.String("brokers", "localhost:9092", "Kafka broker addresses")
		topic     = flag.String("topic", "events", "Topic name")
		messages  = flag.Int("messages", 1000000, "Number of messages to send")
		batchSize = flag.Int("batch", 1000, "Batch size")
		workers   = flag.Int("workers", 10, "Number of producer workers")
	)
	flag.Parse()

	writer := &kafka.Writer{
		Addr:      kafka.TCP(*brokers),
		Topic:     *topic,
		Balancer:  &kafka.LeastBytes{},
		BatchSize: *batchSize,
		Async:     true,
	}
	defer writer.Close()

	ctx := context.Background()

	msgsPerWorker := *messages / *workers
	var wg sync.WaitGroup
	wg.Add(*workers)

	for i := 0; i < *workers; i++ {
		go func(workerID int) {
			defer wg.Done()

			for j := 0; j < msgsPerWorker; j++ {
				msgNum := workerID*msgsPerWorker + j
				msg := kafka.Message{
					Key:   []byte(fmt.Sprintf("key-%d", msgNum)),
					Value: []byte(fmt.Sprintf(`{"id":%d,"timestamp":"%s","data":"message-%d"}`, msgNum, time.Now().Format(time.RFC3339), msgNum)),
				}

				if err := writer.WriteMessages(ctx, msg); err != nil {
					log.Printf("worker %d error writing message %d: %v", workerID, msgNum, err)
				}
			}
		}(i)
	}

	wg.Wait()

	if err := writer.Close(); err != nil {
		log.Fatal("failed to close writer:", err)
	}

	log.Printf("✅ Sent %d messages", *messages)
}
