package store

import (
	"sync"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

type Store struct {
	jobs   []job.Job
	jobsId int
	mu     sync.Mutex
}

func (JobStore *Store) AddJob(jobToAdd job.JobInput) job.Job {
	JobStore.mu.Lock()
	defer JobStore.mu.Unlock()

	JobStore.jobsId = JobStore.jobsId + 1

	newJob := job.Job{
		ID:        JobStore.jobsId,
		Type:      jobToAdd.Type,
		Payload:   jobToAdd.Payload,
		RunAt:     jobToAdd.RunAt,
		Status:    job.StatusPending,
		Attempts:  0,
		CreatedAt: time.Now().UTC(),
	}

	JobStore.jobs = append(JobStore.jobs, newJob)
	return newJob
}

func CreateStore() *Store {
	return &Store{
		jobs: make([]job.Job, 0),
	}
}
