package state

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisStore struct {
	client *redis.Client
	ctx    context.Context
	maxLen int
}

func NewRedisStore(addr string, maxLen int) *RedisStore {
	rdb := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	return &RedisStore{
		client: rdb,
		ctx:    context.Background(),
		maxLen: maxLen,
	}
}

func (r *RedisStore) AddMetric(deviceID, metric string, value float64) error {
	key := deviceID + ":" + metric

	err := r.client.LPush(r.ctx, key, value).Err()
	if err != nil {
		return err
	}

	return r.client.LTrim(r.ctx, key, 0, int64(r.maxLen-1)).Err()
}

func (r *RedisStore) GetMetrics(deviceID, metric string) ([]float64, error) {
	key := deviceID + ":" + metric

	values, err := r.client.LRange(r.ctx, key, 0, -1).Result()
	if err != nil {
		return nil, err
	}

	result := []float64{}
	for _, v := range values {
		f, _ := strconv.ParseFloat(v, 64)
		result = append(result, f)
	}

	return result, nil
}

func (r *RedisStore) Exists(ctx context.Context, key string) (bool, error) {
	res, err := r.client.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

func (r *RedisStore) Set(ctx context.Context, key string, value interface{}, ttl time.Duration) error {
	return r.client.Set(ctx, key, value, ttl).Err()
}

func (r *RedisStore) Close() error {
	if r.client != nil {
		return r.client.Close()
	}
	return nil
}