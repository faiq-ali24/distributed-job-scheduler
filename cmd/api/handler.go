package main

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/application"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

type ApiHandler struct {
	jobServiceRef *application.JobService
}

func NewHandler(jobService *application.JobService) *ApiHandler {
	return &ApiHandler{
		jobServiceRef: jobService,
	}
}

type JobRequest struct {
	Type    job.JobType     `json:"type"`
	Payload json.RawMessage `json:"payload"`
	RunAt   time.Time       `json:"run_at"`
}

func (h *ApiHandler) createJob(w http.ResponseWriter, r *http.Request) {
	var request JobRequest

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}

	jobInput := job.JobInput{
		Type:    request.Type,
		Payload: request.Payload,
		RunAt:   request.RunAt,
	}

	newJob, err := h.jobServiceRef.ValidateAndCreateJob(jobInput)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)

	json.NewEncoder(w).Encode(map[string]any{
		"id":      newJob.ID,
		"success": true,
	})
}

func (h *ApiHandler) getJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))

	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	jobFound, found := h.jobServiceRef.GetJob(id)

	if !found {
		http.Error(w, "Job not Found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	json.NewEncoder(w).Encode(jobFound)
}
