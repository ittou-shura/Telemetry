package models

type Metric struct {
	Version   string 			 `json:"version"`
	DeviceID  string			 `json:"device_id"`
	Timestamp int64				 `json:"timestamp"`
	Type 	  string			 `json:"type"`
	Metrics   map[string]float64 `json:"metrics"`
	Metadata  map[string]string  `json:"metadata"`
}