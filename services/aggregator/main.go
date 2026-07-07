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
	"telemetry-system/pkg/state"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	log.Println("Aggregator service running...")

	//  Metrics server (separate mux)
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())

	metricsServer := &http.Server{
		Addr:    ":8082",
		Handler: metricsMux,
	}

	go func() {
		log.Println("Metrics server running on :8082")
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

	// Read environment variables
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:9092" // fallback for local
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379" // fallback for local
	}

	// Kafka queues
	inQ := queue.NewKafkaQueue(kafkaBroker, "processed-metrics", "aggregators")
	dlq := queue.NewKafkaQueue(kafkaBroker, "processed-metrics-dlq", "")

	//  Redis store
	store := state.NewRedisStore(redisAddr, 10)

	//  Cleanup resources
	defer func() {
		inQ.Close()
		dlq.Close()
		store.Close()
	}()

	//  Aggregator
	agg := NewAggregator(store)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		agg.Start(ctx, inQ, dlq)
	}()

	//  Wait for shutdown signal
	<-ctx.Done()

	log.Println("Aggregator shutting down...")

	//  Wait for aggregator to finish
	wg.Wait()

	//  Shutdown metrics server
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()

	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Println("metrics shutdown error:", err)
	}

	log.Println("Aggregator exited cleanly")
}