package application

import (
	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/jobdefs"
)

type JobRepository interface {
	AddJob(job.JobInput) job.Job
	GetJob(id int) (job.Job, bool)
}

type JobService struct {
	jobStore JobRepository
}

func (js *JobService) ValidateAndCreateJob(jobInput job.JobInput) (job.Job, error) {
	if err := job.IsValidJob(jobInput); err != nil {
		return job.Job{}, err
	}

	if err := jobdefs.ValidatePayload(jobInput.Type, jobInput.Payload); err != nil {
		return job.Job{}, err
	}

	newJob := js.jobStore.AddJob(jobInput)

	return newJob, nil
}

func NewJobService(jobRepo JobRepository) *JobService {
	return &JobService{
		jobStore: jobRepo,
	}
}

func (js *JobService) GetJob(id int) (job.Job, bool) {
	return js.jobStore.GetJob(id)
}
