package queue

import "telemetry-system/pkg/models"

type ChannelQueue struct {
	ch chan models.Metric
}

func NewChannelQueue(buffer int) *ChannelQueue {
	return &ChannelQueue {
		ch: make(chan models.Metric, buffer),
	}
}

func (q *ChannelQueue) Publish(metric models.Metric) error {
	q.ch <- metric
	return nil
}

func (q *ChannelQueue) Consume() (models.Metric, error) {
	m := <- q.ch
	return m, nil
}