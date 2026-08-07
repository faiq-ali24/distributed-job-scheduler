package store

import (
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

type Store struct {
	jobs []job.Job
	// TODO(post-db): Replace process-local sequential IDs with database-backed, non-enumerable identifiers.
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

func NewStore() *Store {
	return &Store{
		jobs: make([]job.Job, 0),
	}
}

func (s *Store) GetJob(id int) (job.Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, currJob := range s.jobs {
		if currJob.ID == id {
			return currJob, true
		}
	}

	return job.Job{}, false
}

func (s *Store) ClaimNextJob() (job.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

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
		err = errors.New("No Pending jobs")
	}
	return *jobToReturn, err
}

func (s *Store) CompleteJob(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := s.updateJobStatus(id, job.StatusCompleted)
	if err != nil {
		return err
	}

	return nil
}

func (s *Store) FailJob(id int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := s.updateJobStatus(id, job.StatusFailed)
	if err != nil {
		return err
	}

	return nil
}

func (s *Store) updateJobStatus(id int, jobNextStatus job.Status) (*job.Job, error) {
	jobToUpdate, found := s.findJobByID(id)

	if !found {
		return jobToUpdate, errors.New("No job found")
	}

	if !job.IsValidNextStatus(jobToUpdate.Status, jobNextStatus) {
		return jobToUpdate, errors.New("Invalid Status")
	}

	jobToUpdate.Status = jobNextStatus

	return jobToUpdate, nil
}

func (s *Store) findJobByID(id int) (*job.Job, bool) {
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
