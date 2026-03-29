package main

import (
	"log"
	"net/http"

	"telemetry-system/pkg/queue"
	"telemetry-system/services/ingestion"
	"telemetry-system/services/worker"
)

func main() {

	q := queue.NewChannelQueue(100)

	for i := 1; i <= 3; i++ {
		go worker.StartWorker(i, q)
	}


	handler := &ingestion.Handler{Q: q}

	http.HandleFunc("/ws", handler.HandleWS)

	log.Println("Server running on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}