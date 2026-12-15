package gateway

import (
	"encoding/json"
	"net/http"
)

type modelListResponse struct {
	Object string       `json:"object"`
	Data   []modelEntry `json:"data"`
}

type modelEntry struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
}

func (s *Server) handleModels(w http.ResponseWriter, _ *http.Request) {
	data := make([]modelEntry, len(s.models))
	for i, id := range s.models {
		data[i] = modelEntry{
			ID:      id,
			Object:  "model",
			Created: s.createdAt,
			OwnedBy: "tachyon",
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(modelListResponse{
		Object: "list",
		Data:   data,
	})
}
