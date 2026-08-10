package store

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/google/uuid"
)

type Store struct {
	jobs []job.Job
	mu   sync.Mutex
}

func (JobStore *Store) AddJob(ctx context.Context, jobToAdd job.JobInput) (job.Job, error) {
	if err := ctx.Err(); err != nil {
		return job.Job{}, err
	}

	JobStore.mu.Lock()
	defer JobStore.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return job.Job{}, err
	}

	nextJobID := uuid.New()

	newJob := job.Job{
		ID:        nextJobID,
		Type:      jobToAdd.Type,
		Payload:   jobToAdd.Payload,
		RunAt:     jobToAdd.RunAt,
		Status:    job.StatusPending,
		Attempts:  0,
		CreatedAt: time.Now().UTC(),
	}

	JobStore.jobs = append(JobStore.jobs, newJob)
	return newJob, nil
}

func NewStore() *Store {
	return &Store{
		jobs: make([]job.Job, 0),
	}
}

func (s *Store) GetJob(ctx context.Context, id uuid.UUID) (job.Job, bool, error) {
	if err := ctx.Err(); err != nil {
		return job.Job{}, false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return job.Job{}, false, err
	}

	for _, currJob := range s.jobs {
		if currJob.ID == id {
			return currJob, true, nil
		}
	}

	return job.Job{}, false, nil
}

func (s *Store) ClaimNextJob(ctx context.Context) (job.Job, bool, error) {
	if err := ctx.Err(); err != nil {
		return job.Job{}, false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return job.Job{}, false, err
	}

	filteredJobs := make([]job.Job, 0)

	for _, currentJob := range s.jobs {
		jobRunAt := currentJob.RunAt
		if currentJob.Status == job.StatusPending && (jobRunAt.Equal(time.Now().UTC()) || jobRunAt.Before(time.Now().UTC())) {
			filteredJobs = append(filteredJobs, currentJob)
		}
	}

	sort.Slice(filteredJobs, func(i, j int) bool {
		return filteredJobs[i].RunAt.Before(filteredJobs[j].RunAt)
	})

	jobToReturn := &job.Job{}
	var err error = nil

	if len(filteredJobs) > 0 {
		jobToReturn, err = s.updateJobStatus(filteredJobs[0].ID, job.StatusRunning)
		jobToReturn.Attempts++
	} else {
		return job.Job{}, false, nil
	}
	return *jobToReturn, true, err
}

func (s *Store) CompleteJob(ctx context.Context, id uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	_, err := s.updateJobStatus(id, job.StatusCompleted)
	if err != nil {
		return err
	}

	return nil
}

func (s *Store) FailJob(ctx context.Context, id uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	_, err := s.updateJobStatus(id, job.StatusFailed)
	if err != nil {
		return err
	}

	return nil
}

func (s *Store) updateJobStatus(id uuid.UUID, jobNextStatus job.Status) (*job.Job, error) {
	jobToUpdate, found := s.findJobByID(id)

	if !found {
		return jobToUpdate, job.ErrTransitionRejected
	}

	if !job.IsValidNextStatus(jobToUpdate.Status, jobNextStatus) {
		return jobToUpdate, job.ErrTransitionRejected
	}

	jobToUpdate.Status = jobNextStatus

	return jobToUpdate, nil
}

func (s *Store) findJobByID(id uuid.UUID) (*job.Job, bool) {
	var jobFound *job.Job
	var found bool = false

	for i := 0; i < len(s.jobs); i++ {
		if s.jobs[i].ID == id {
			jobFound = &s.jobs[i]
			found = true
		}
	}

	return jobFound, found
}
