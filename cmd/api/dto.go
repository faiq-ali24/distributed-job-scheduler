package main

import (
	"encoding/json"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/google/uuid"
)

type CreateJobRequest struct {
	Type    job.JobType     `json:"type"`
	Payload json.RawMessage `json:"payload"`
	RunAt   time.Time       `json:"run_at"`
}

type CreateJobResponse struct {
	ID uuid.UUID `json:"id"`
}

type GetJobResponse struct {
	ID      uuid.UUID       `json:"id"`
	Status  job.Status      `json:"status"`
	Type    job.JobType     `json:"type"`
	Payload json.RawMessage `json:"payload"`
	RunAt   time.Time       `json:"run_at"`
}
