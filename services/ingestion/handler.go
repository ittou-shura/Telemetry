package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"telemetry-system/pkg/models"
	"telemetry-system/pkg/queue"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/time/rate"
)

type Handler struct {
	Q queue.Queue
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

var (
	ingestionRequests = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "ingestion_requests_total",
			Help: "Total number of incoming WebSocket messages",
		},
	)
)

func init() {
	prometheus.MustRegister(ingestionRequests)
}

func (h *Handler) HandleWS(w http.ResponseWriter, r *http.Request) {
	// Per-client limiter (per connection)
	limiter := rate.NewLimiter(50, 100)

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade error:", err)
		return
	}
	defer conn.Close()

	log.Printf("New connection from %s\n", r.RemoteAddr)

	// Bounded buffer
	bufferSize := 1000
	buffer := make(chan models.Metric, bufferSize)

	// Worker pool
	workerCount := 5
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for m := range buffer {
				err := h.Q.Publish(m)
				if err != nil {
					log.Println("queue error:", err)
				}
			}
		}(i)
	}

	// Read loop
	for {
		// 1. Adaptive throttling
		if len(buffer) > int(0.8*float64(bufferSize)) {
			log.Println("ingestion buffer high → slowing reads")
			time.Sleep(100 * time.Millisecond)
		}

		// 2. Read message
		_, msg, err := conn.ReadMessage()
		if err != nil {
			log.Println("read error:", err)
			break // IMPORTANT: break, not return
		}

		ingestionRequests.Inc()

		// 3. Rate limit
		if !limiter.Allow() {
			log.Println("rate limit exceeded")
			_ = conn.WriteMessage(
				websocket.TextMessage,
				[]byte("RATE_LIMIT_EXCEEDED"),
			)
			continue
		}

		// 4. Parse + validate
		var m models.Metric
		if err := json.Unmarshal(msg, &m); err != nil {
			log.Println("invalid JSON:", err)
			continue
		}

		if err := m.Validate(); err != nil {
			log.Println("invalid metric:", err)
			continue
		}

		// 5. Backpressure (blocks if full)
		buffer <- m
	}

	// ✅ Cleanup (now reachable)
	close(buffer) // signal workers to stop
	wg.Wait()     // wait for workers to finish

	log.Println("connection closed, ingestion stopped")
}