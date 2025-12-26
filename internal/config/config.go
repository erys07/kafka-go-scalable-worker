package config

import (
	"time"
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

func LoadDefault() WorkerConfig {
	return WorkerConfig{
		Brokers:        []string{"localhost:9092"},
		Topic:          "events",
		GroupID:        "worker-1m",
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		ProcessTimeout: 3 * time.Second,
		Workers:        300,
		Buffer:         20000,
	}
}

// Implement worker.Config interface
func (c WorkerConfig) GetWorkers() int {
	return c.Workers
}

func (c WorkerConfig) GetBuffer() int {
	return c.Buffer
}

func (c WorkerConfig) GetProcessTimeout() time.Duration {
	return c.ProcessTimeout
}
