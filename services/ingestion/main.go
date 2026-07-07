package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"telemetry-system/pkg/queue"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:9092" // fallback for local dev
	}

	log.Println("Using Kafka broker:", kafkaBroker)
	
	// Kafka queue
	q := queue.NewKafkaQueue(kafkaBroker, "raw-metrics", "ingestion")

	defer func() {
		if err := q.Close(); err != nil {
			log.Println("error closing queue:", err)
		}
	}()

	handler := &Handler{Q: q}

	// Router
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", handler.HandleWS)
	mux.Handle("/metrics", promhttp.Handler())

	// HTTP server with timeouts (important)
	server := &http.Server{
		Addr:         ":8085",
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// Run server in goroutine
	go func() {
		log.Println("Ingestion service running on :8085")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	// Graceful shutdown setup
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	<-stop // wait for signal

	log.Println("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("server shutdown error: %v", err)
	}

	log.Println("Server exited cleanly")
}