package application

import (
	"github.com/faiq-ali24/distributed-job-scheduler/internal/handlers"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/store"
)

type JobService struct {
	storeRef *store.Store
}

func (js *JobService) ValidateAndCreateJob(jobInput job.JobInput) (job.Job, error) {
	if err := job.IsValidJob(jobInput); err != nil {
		return job.Job{}, err
	}

	if err := handlers.IsValidPayload(jobInput.Type, jobInput.Payload); err != nil {
		return job.Job{}, err
	}

	newJob := js.storeRef.AddJob(jobInput)

	return newJob, nil
}

func NewJobService(jobStore *store.Store) *JobService {
	return &JobService{
		storeRef: jobStore,
	}
}

func (js *JobService) GetJob(id int) (job.Job, bool) {
	return js.storeRef.GetJob(id)
}
