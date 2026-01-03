package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/Atharva7007/go-log-ingestor/internal/types"
	"github.com/Atharva7007/go-log-ingestor/internal/worker"
	"github.com/google/uuid"
)

type LogHandler struct {
	wp *worker.WorkerPool
}

func NewLogHandler(wp *worker.WorkerPool) *LogHandler {
	fmt.Println("Creating new LogHandler...")
	return &LogHandler{wp: wp}
}

type jsonRequest struct {
	Level   string `json:"level"`
	Message string `json:"message"`
}

func (lh *LogHandler) HandleIngest(w http.ResponseWriter, r *http.Request) {
	var req jsonRequest
	err := json.NewDecoder(r.Body).Decode(&req)

	if err != nil {
		fmt.Println("Ran into some issue while decoding JSON request")
		http.Error(w, "Could not decode JSON Request", http.StatusBadRequest)
		return
	}

	if req.Message == "" {
		http.Error(w, "Request message cannot be empty", http.StatusBadRequest)
		return
	}

	logjob := types.LogJob{ID: uuid.New().String(), Timestamp: time.Now(), Level: req.Level, Message: req.Message}

	lh.wp.JobQueue <- logjob

	w.WriteHeader(http.StatusAccepted)

}
