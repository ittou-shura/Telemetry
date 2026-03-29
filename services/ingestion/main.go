package main

import (
	"log"
	"net/http"

	"telemetry-system/pkg/queue"
)

func main() {
	q := queue.NewChannelQueue(100)

	handler := &Handler{q: q}

	http.HandleFunc("/ws", handler.handleWS)

	log.Println("Ingestion service running on :8080")

	log.Fatal(http.ListenAndServe(":8080", nil))
}