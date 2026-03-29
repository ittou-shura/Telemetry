package models

import "fmt"

type Metric struct {
	Version   string 			 `json:"version"`
	DeviceID  string			 `json:"device_id"`
	Timestamp int64				 `json:"timestamp"`
	Type 	  string			 `json:"type"`
	Metrics   map[string]float64 `json:"metrics"`
	Metadata  map[string]string  `json:"metadata"`
}


func (m *Metric) Validate() error {
	if m.DeviceID == "" {
		return fmt.Errorf("device_id is required")
	}

	if m.Timestamp == 0 {
		return fmt.Errorf("timestamp is required")
	}

	if len(m.Metrics) == 0 {
		return fmt.Errorf("metrics cannot be empty")
	}

	return nil
}