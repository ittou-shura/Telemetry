package queue

import "telemetry-system/pkg/models"

type Message struct {
    Value     models.Metric
    Raw       []byte

    DecodeErr error

    Partition int
    Offset    int64

    commitFn  func() error
}

func (m *Message) Commit() error {
    if m.commitFn != nil {
        return m.commitFn()
    }
    return nil
}