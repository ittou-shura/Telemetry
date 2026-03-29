package ingestion

import (
	"encoding/json"
	"log"
	"net/http"

	"telemetry-system/pkg/models"
	"telemetry-system/pkg/queue"

	"github.com/gorilla/websocket"
)

type Handler struct {
	Q queue.Queue
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func (h *Handler) HandleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Println("upgrade error:", err)
		return
	}

	log.Printf("New connection from %s\n", r.RemoteAddr)

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			log.Println("read error:", err)
			return
		}

		var m models.Metric
		err = json.Unmarshal(msg, &m)
		if err := m.Validate(); err != nil {
			log.Println("invalid JSON:", err)
			continue
		}

		err = h.Q.Publish(m)
		if err != nil {
			log.Println("queue error:", err)
		}
		log.Printf("Received metric from %s\n", m.DeviceID)
	}
}