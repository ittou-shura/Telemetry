package queue

import (
	"context"

	"encoding/json"
	"telemetry-system/pkg/models"

	"github.com/segmentio/kafka-go"
)

type KafkaQueue struct {
	writer *kafka.Writer
	reader *kafka.Reader
}

func NewKafkaQueue(broker string, topic string, groupID string) *KafkaQueue {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    topic,
		Balancer: &kafka.Hash{},
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: groupID,
	})

	return &KafkaQueue{
		writer: writer,
		reader: reader,
	}
}

func (k *KafkaQueue) Publish(m models.Metric) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}

	return k.writer.WriteMessages(context.Background(),
		kafka.Message{
			Key:   []byte(m.DeviceID), 
			Value: data,
		},
	)
}

func (k *KafkaQueue) Consume() (*Message, error) {
	msg, err := k.reader.FetchMessage(context.Background())
	if err != nil {
		return nil, err
	}

	var m models.Metric
	err = json.Unmarshal(msg.Value, &m)

	return &Message{
		Value:     m,
		Raw:       msg.Value,
		DecodeErr: err,
		Partition: msg.Partition,
		Offset:    msg.Offset,
		commitFn:  func() error {
			return k.reader.CommitMessages(context.Background(), msg)
		},
	}, nil
}

func (k *KafkaQueue) PublishRaw(data []byte) error {
	return k.writer.WriteMessages(context.Background(),
		kafka.Message{
			Value: data,
		},
	)
}

func (k *KafkaQueue) Close() error {
	var err1, err2 error

	if k.writer != nil {
		err1 = k.writer.Close()
	}

	if k.reader != nil {
		err2 = k.reader.Close()
	}

	if err1 != nil {
		return err1
	}
	return err2
}