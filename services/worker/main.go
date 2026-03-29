package main

import (
	"log"

	"telemetry-system/pkg/queue"
)

func main() {
	q := queue.NewChannelQueue(100)

	// start multiple workers (concurrency!)
	numWorkers := 3

	for i := 1; i <= numWorkers; i++ {
		go startWorker(i, q)
	}

	log.Println("Worker service running...")

	select {} // block forever
}