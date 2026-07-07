package models

import (
	"errors"
	"fmt"
	"time"
)

// Metric represents telemetry data sent by devices
type Metric struct {
	Version   string             `json:"version"`
	DeviceID  string             `json:"device_id"`
	Timestamp int64              `json:"timestamp"` // milliseconds
	Type      string             `json:"type"`
	Metrics   map[string]float64 `json:"metrics"`
	Metadata  map[string]string  `json:"metadata,omitempty"`
}

//
// 🔍 Validation
//

func (m *Metric) Validate() error {
	//  Version
	if m.Version == "" {
		return errors.New("version is required")
	}

	if m.Version != "v1" {
		return fmt.Errorf("unsupported version: %s", m.Version)
	}

	//  DeviceID
	if m.DeviceID == "" {
		return errors.New("device_id is required")
	}

	//  Type
	if m.Type == "" {
		return errors.New("type is required")
	}

	//  Timestamp (frontend sends ms → convert)
	if m.Timestamp == 0 {
		return errors.New("timestamp is required")
	}

	ts := m.Timestamp / 1000 // convert ms → seconds
	now := time.Now().Unix()

	if ts > now+60 {
		return fmt.Errorf("timestamp too far in future: %d", m.Timestamp)
	}

	if ts < now-86400 {
		return fmt.Errorf("timestamp too old: %d", m.Timestamp)
	}

	//  Metrics
	if len(m.Metrics) == 0 {
		return errors.New("metrics cannot be empty")
	}

	for name, value := range m.Metrics {

		if name == "" {
			return errors.New("metric name cannot be empty")
		}

		if value < 0 {
			return fmt.Errorf("metric %s has negative value: %f", name, value)
		}

		if value > 1e6 {
			return fmt.Errorf("metric %s too large: %f", name, value)
		}

		//  domain-specific validation
		switch name {
			case "cpu":
				if value > 100 {
					return fmt.Errorf("cpu cannot exceed 100: %f", value)
				}
		}
	}

	return nil
}