package main

import (
	"encoding/json"
	"net/http"
	"strconv"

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

func (h *ApiHandler) createJob(w http.ResponseWriter, r *http.Request) {
	var request CreateJobRequest

	// TODO(post-db): Limit the request body size and reject trailing JSON after the first request object.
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

	// TODO(post-db): Handle and log response encoding failures.
	json.NewEncoder(w).Encode(CreateJobResponse{
		ID: newJob.ID,
	})
}

func (h *ApiHandler) getJob(w http.ResponseWriter, r *http.Request) {
	// TODO(post-db): Reject zero and negative job IDs as invalid requests.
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

	// TODO(post-db): Return only explicitly public fields and avoid exposing the raw job payload by default.
	jobToReturn := GetJobResponse{
		ID:      jobFound.ID,
		Status:  jobFound.Status,
		Type:    jobFound.Type,
		Payload: jobFound.Payload,
		RunAt:   jobFound.RunAt,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	// TODO(post-db): Handle and log response encoding failures.
	json.NewEncoder(w).Encode(jobToReturn)
}
