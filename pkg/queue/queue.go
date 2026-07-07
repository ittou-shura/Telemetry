package queue

import "telemetry-system/pkg/models"

type Queue interface {
	Publish(metric models.Metric) error
	Consume() (*Message, error)
	PublishRaw([]byte) error 
	Close() error
}
