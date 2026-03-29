package worker

import (
	"fmt"
	"log"

	"telemetry-system/pkg/models"
	"telemetry-system/pkg/queue"
)

func StartWorker(id int, q queue.Queue) {
	log.Printf("Worker %d started\n", id)

	for {
		m, err := q.Consume()
		if err != nil {
			log.Println("consume error:", err)
			continue
		}

		processMetric(id, m)
	}
}

func processMetric(workerID int, m models.Metric) {
	fmt.Printf("[Worker %d] Processing device: %s | CPU: %.2f\n",
		workerID,
		m.DeviceID,
		m.Metrics["cpu"],
	)
}