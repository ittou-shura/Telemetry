package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"telemetry-system/pkg/queue"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	log.Println("Worker service running...")

	//  Metrics server (separate mux)
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())

	metricsServer := &http.Server{
		Addr:    ":8081",
		Handler: metricsMux,
	}

	go func() {
		log.Println("Metrics server running on :8081")
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Println("metrics server error:", err)
		}
	}()

	//  Root context
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	//  Signal handling
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		log.Println("Received signal:", sig)
		cancel()
	}()

	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092" // fallback for local dev
	}

	qIn := queue.NewKafkaQueue(broker, "raw-metrics", "workers")
	qOut := queue.NewKafkaQueue(broker, "processed-metrics", "")
	dlq := queue.NewKafkaQueue(broker, "raw-metrics-dlq", "")

	defer func() {
		qIn.Close()
		qOut.Close()
		dlq.Close()
	}()

	//  Worker pool
	workerCount := 3
	var wg sync.WaitGroup

	for i := 1; i <= workerCount; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			StartWorker(ctx, id, qIn, qOut, dlq)
		}(i)
	}

	//  Wait for shutdown signal
	<-ctx.Done()

	log.Println("Worker service shutting down...")

	//  Wait for workers to finish
	wg.Wait()

	//  Shutdown metrics server
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()

	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Println("metrics shutdown error:", err)
	}

	log.Println("Worker service exited cleanly")
}