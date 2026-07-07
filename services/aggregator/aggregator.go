package main

import (
	"context"
	"fmt"
	"log"
	"time"
	"sync"

	"telemetry-system/pkg/models"
	"telemetry-system/pkg/queue"
	"telemetry-system/pkg/state"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	aggProcessed = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_processed_total",
			Help: "Total messages processed by aggregator",
		},
	)

	aggLatency = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "aggregator_processing_time_seconds",
			Help:    "Time taken to process messages",
			Buckets: prometheus.DefBuckets,
		},
	)

	aggRetry = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_retry_total",
			Help: "Retry attempts in aggregator",
		},
	)

	aggDLQ = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "aggregator_dlq_total",
			Help: "Messages sent to DLQ by aggregator",
		},
	)
)

func init() {
	prometheus.MustRegister(aggProcessed, aggLatency, aggRetry, aggDLQ)
}

type Aggregator struct {
	store state.StateStore
}

func NewAggregator(store state.StateStore) *Aggregator {
	return &Aggregator{store : store}
}


func (a *Aggregator) Start(
	ctx context.Context,
	inQ queue.Queue,
	dlq queue.Queue,
) {
	log.Println("Aggregator started")

	bufferSize := 1000
	buffer := make(chan *queue.Message, bufferSize)

	workerCount := 5

	var wg sync.WaitGroup

	//  Worker pool
	for i := 0; i < workerCount; i++ {
		wg.Add(1)

		go func(workerID int) {
			defer wg.Done()

			for msg := range buffer {
				a.handleMessage(ctx, msg, dlq, time.Now())
			}
		}(i)
	}

	//  Consume loop
	for {
		select {
		case <-ctx.Done():
			log.Println("shutdown signal received -> stopping consumption")

			close(buffer) // stop feeding workers

			//  wait for workers to finish
			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()

			select {
			case <-done:
				log.Println("all workers drained → exiting cleanly")
			case <-time.After(10 * time.Second):
				log.Println("forced shutdown (timeout)")
			}

			return
		default:
		}

		if len(buffer) > int(0.8*float64(bufferSize)) {
			log.Println("high pressure -> slowing consumption")
			time.Sleep(200 * time.Millisecond)
		}

		msg, err := inQ.Consume()
		if err != nil {
			log.Println("consume error:", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		//  Backpressure
		buffer <- msg
	}
}

func (a *Aggregator) handleMessage(
	ctx context.Context,
	msg *queue.Message,
	dlq queue.Queue,
	start time.Time,
) {
	if msg.DecodeErr != nil {
		log.Println("invalid message -> DLQ")

		if err := sendToDLQ(dlq, msg); err != nil {
			log.Println("DLQ failed -> NOT committing (will retry)")
			return
		}

		if err := commitWithRetry(msg); err != nil {
			log.Println("commit failed:", err)
		}
		return
	}

	m := msg.Value

	key := fmt.Sprintf("processed:%s:%d", m.DeviceID, m.Timestamp)

	exists, err := a.store.Exists(ctx, key)
	if err != nil {
		log.Println("idempotency check failed (fail-open):", err)
	} else if exists {
		if err := commitWithRetry(msg); err != nil {
			log.Println("commit failed:", err)
		}
		return
	}

	err = a.processWithRetry(m)
	if err != nil {
		log.Println("aggregator processing failed -> DLQ")

		if err := sendToDLQ(dlq, msg); err != nil {
			log.Println("DLQ failed -> NOT committing (will retry)")
			return 
		}

		if err := commitWithRetry(msg); err != nil {
			log.Println("commit failed:", err)
		}

		return
	}

	if err := a.store.Set(ctx, key, 1, time.Hour); err != nil {
		log.Println("failed to mark idempotency key:", err)
	}

	if err := commitWithRetry(msg); err != nil {
		log.Println("commit failed:", err)
	}

	aggProcessed.Inc()
	aggLatency.Observe(time.Since(start).Seconds())
}

func (a *Aggregator) processWithRetry(m models.Metric) error {
	backoffs := []time.Duration{
		100 * time.Millisecond,
		500 * time.Millisecond,
		1 * time.Second,
	}

	var err error

	for i := 0; i < len(backoffs); i++ {
		err = a.process(m)
		if err == nil {
			return nil
		}

		aggRetry.Inc()
		time.Sleep(backoffs[i])
	}

	return err
}

func (a *Aggregator) process(m models.Metric) error {
	deviceID := m.DeviceID

	for metricName, value := range m.Metrics {

		if err := a.store.AddMetric(deviceID, metricName, value); err != nil {
			return err
		}

		values, err := a.store.GetMetrics(deviceID, metricName)
		if err != nil {
			return err
		}

		sum := 0.0
		for _, v := range values {
			sum += v
		}

		avg := sum / float64(len(values))

		log.Printf(
			"[Aggregator] device=%s metric=%s value=%.2f avg=%.2f",
			deviceID, metricName, value, avg,
		)

		if value > avg*1.5 {
			log.Printf(
				"[ANOMALY] device=%s metric=%s value=%.2f",
				deviceID, metricName, value,
			)
		}
	}

	return nil
}


func commitWithRetry(msg *queue.Message) error {
	backoffs := []time.Duration{
		100 * time.Millisecond,
		500 * time.Millisecond,
		1 * time.Second,
	}

	var err error

	for i := 0; i < len(backoffs); i++ {
		err = msg.Commit()
		if err == nil {
			return nil
		}

		log.Println("commit retry failed:", err)
		time.Sleep(backoffs[i])
	}

	log.Println("commit permanently failed after retries")
	return err
}

func sendToDLQ(dlq queue.Queue, msg *queue.Message) error {
	if err := dlq.PublishRaw(msg.Raw); err != nil {
		log.Println("DLQ publish failed:", err)
		return err
	}

	aggDLQ.Inc()
	return nil
}