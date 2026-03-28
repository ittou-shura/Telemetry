package queue

import "telemetry-system/pkg/models"

type Queue interface {
	Publish(metric models.Metric) error
	Consume() (models.Metric, error)
}
