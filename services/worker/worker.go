package main

import (
	"context"
	"log"
	"strconv"
	"time"
	"sync"

	"telemetry-system/pkg/models"
	"telemetry-system/pkg/queue"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	workerProcessed = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "worker_processed_total",
			Help: "Total messages processed by workers",
		},
	)

	workerLatency = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "worker_processing_time_seconds",
			Help:    "Time taken to process messages",
			Buckets: prometheus.DefBuckets,
		},
	)

	workerRetry = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "worker_retry_total",
			Help: "Retry attempts by workers",
		},
		[]string{"worker_id"},
	)

	workerDLQ = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "worker_dlq_total",
			Help: "Total messages sent to DLQ",
		},
	)

	partitionLoad = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "worker_partition_messages_total",
			Help: "Number of messages processed per partition",
		},
		[]string{"partition"},
	)
)

func init() {
	prometheus.MustRegister(
		workerProcessed,
		workerLatency,
		workerRetry,
		workerDLQ,
		partitionLoad,
	)
}

func StartWorker(ctx context.Context, id int, inQ queue.Queue, outQ queue.Queue, dlq queue.Queue) {
	log.Printf("Worker %d started\n", id)

	bufferSize := 1000
	buffer := make(chan *queue.Message, bufferSize)

	workerCount := 5

	var wg sync.WaitGroup

	//  Worker pool
	for i := 0; i < workerCount; i++ {
		wg.Add(1)

		go func(wid int) {
			defer wg.Done()

			for msg := range buffer {
				handleMessage(ctx, wid, msg, outQ, dlq)
			}
		}(i)
	}

	//  Consume loop
	for {
		select {
		case <-ctx.Done():
			log.Println("shutdown signal received -> stopping consumption")
			close(buffer)   // stop workers input
			wg.Wait()       // wait for all workers to finish
			log.Println("all workers drained -> exiting")
			return
		default:
		}

		if len(buffer) > int(0.8*float64(bufferSize)) {
			time.Sleep(200 * time.Millisecond)
		}

		msg, err := inQ.Consume()
		if err != nil {
			log.Println("consume error:", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		buffer <- msg
	}
}

func handleMessage(
	ctx context.Context,
	workerID int,
	msg *queue.Message,
	outQ queue.Queue,
	dlq queue.Queue,
) {
	start := time.Now()

	//  Decode error handling
	if msg.DecodeErr != nil {
		log.Println("invalid message -> DLQ")

		if err := sendToDLQ(dlq, msg); err != nil {
			log.Println("DLQ failed -> NOT committing (will retry)")
			return
		}

		_ = commitWithRetry(msg)
		return
	}

	m := msg.Value

	log.Printf(
		"[Worker %d] device=%s partition=%d offset=%d",
		workerID,
		m.DeviceID,
		msg.Partition,
		msg.Offset,
	)

	partitionLoad.WithLabelValues(strconv.Itoa(msg.Partition)).Inc()

	//  Retry logic
	err := handleWithRetry(m, outQ, workerID)
	if err != nil {
		log.Println("processing failed after retries -> DLQ")

		if err := sendToDLQ(dlq, msg); err != nil {
			log.Println("DLQ failed -> NOT committing (will retry)")
			return
		}

		_ = commitWithRetry(msg)
		return
	}

	//  Commit AFTER success
	if err := commitWithRetry(msg); err != nil {
		log.Println("commit failed:", err)
	}

	workerProcessed.Inc()
	workerLatency.Observe(time.Since(start).Seconds())
}

func handleWithRetry(m models.Metric, outQ queue.Queue, workerID int) error {
	backoffs := []time.Duration{
		100 * time.Millisecond,
		500 * time.Millisecond,
		1 * time.Second,
	}

	var err error

	for i := 0; i < len(backoffs); i++ {
		err = process(m, outQ)
		if err == nil {
			return nil
		}

		workerRetry.WithLabelValues(strconv.Itoa(workerID)).Inc()
		time.Sleep(backoffs[i])
	}

	return err
}

func process(m models.Metric, outQ queue.Queue) error {
	return outQ.Publish(m)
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

	workerDLQ.Inc()
	return nil
}