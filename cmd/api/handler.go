package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/application"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/google/uuid"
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
		log.Println("error while decoding body: %v", err)
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}

	jobInput := job.JobInput{
		Type:    request.Type,
		Payload: request.Payload,
		RunAt:   request.RunAt,
	}
	ctx := r.Context()
	newJob, err := h.jobServiceRef.ValidateAndCreateJob(ctx, jobInput)

	if err != nil {
		if errors.Is(err, application.ErrInvalidJob) {
			http.Error(w, application.ErrInvalidJob.Error(), http.StatusBadRequest)
		} else {
			log.Printf("error while creating a job %v", err)
			http.Error(w, "Something went wrong", http.StatusInternalServerError)
		}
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
	id, err := uuid.Parse(r.PathValue("id"))

	if err != nil || id == uuid.Nil {
		http.Error(w, "invalid job ID", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	jobFound, found, err := h.jobServiceRef.GetJob(ctx, id)

	if err != nil {
		log.Printf("%v", err)
		http.Error(w, "Something went wrong", http.StatusInternalServerError)
		return
	}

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
