package application

import (
	"context"
	"fmt"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/jobdefs"
	"github.com/google/uuid"
)

type JobRepository interface {
	AddJob(context.Context, job.JobInput) (job.Job, error)
	GetJob(context.Context, uuid.UUID) (job.Job, bool, error)
}

type JobService struct {
	jobStore JobRepository
}

func (js *JobService) ValidateAndCreateJob(ctx context.Context, jobInput job.JobInput) (job.Job, error) {
	if err := job.IsValidJob(jobInput); err != nil {
		return job.Job{}, fmt.Errorf("invalid client request: %w cause: %w", ErrInvalidJob, err)
	}

	if err := jobdefs.ValidatePayload(jobInput.Type, jobInput.Payload); err != nil {
		return job.Job{}, fmt.Errorf("invalid client request: %w cause: %w", ErrInvalidJob, err)
	}

	newJob, addJobErr := js.jobStore.AddJob(ctx, jobInput)

	if addJobErr != nil {
		return job.Job{}, fmt.Errorf("error while creating job: %w", addJobErr)
	}
	return newJob, addJobErr
}

func NewJobService(jobRepo JobRepository) *JobService {
	return &JobService{
		jobStore: jobRepo,
	}
}

func (js *JobService) GetJob(ctx context.Context, id uuid.UUID) (job.Job, bool, error) {
	jobFound, found, err := js.jobStore.GetJob(ctx, id)
	if err != nil {
		return job.Job{}, false, fmt.Errorf("error while getting a job. cause: %w", err)
	} else if !found {
		return job.Job{}, false, nil
	}
	return jobFound, true, nil
}
