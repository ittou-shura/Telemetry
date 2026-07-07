package state

import (
	"context"
	"time"
)

type StateStore interface {
	AddMetric(deviceID, metric string, value float64) error
	GetMetrics(deviceID, metric string) ([]float64, error)

	Exists(ctx context.Context, key string) (bool, error)
	Set(ctx context.Context, key string, value interface{}, ttl time.Duration) error
	
	Close() error
}