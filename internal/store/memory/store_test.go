package store_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	jobstore "github.com/faiq-ali24/distributed-job-scheduler/internal/store"
)

func TestAddJobAndGetJob(t *testing.T) {
	s := jobstore.NewStore()
	runAt := time.Now().UTC().Add(time.Hour).Truncate(time.Millisecond)
	payload := json.RawMessage(`{"message":"hello"}`)
	input := job.JobInput{
		Type:    job.PrintMessage,
		Payload: payload,
		RunAt:   runAt,
	}

	beforeCreation := time.Now().UTC()
	created := s.AddJob(input)
	afterCreation := time.Now().UTC()

	if created.ID != 1 {
		t.Fatalf("AddJob() ID = %d, want 1", created.ID)
	}
	if created.Type != input.Type {
		t.Errorf("AddJob() Type = %q, want %q", created.Type, input.Type)
	}
	if !bytes.Equal(created.Payload, input.Payload) {
		t.Errorf("AddJob() Payload = %s, want %s", created.Payload, input.Payload)
	}
	if !created.RunAt.Equal(input.RunAt) {
		t.Errorf("AddJob() RunAt = %v, want %v", created.RunAt, input.RunAt)
	}
	if created.Status != job.StatusPending {
		t.Errorf("AddJob() Status = %q, want %q", created.Status, job.StatusPending)
	}
	if created.Attempts != 0 {
		t.Errorf("AddJob() Attempts = %d, want 0", created.Attempts)
	}
	if created.CreatedAt.Before(beforeCreation) || created.CreatedAt.After(afterCreation) {
		t.Errorf(
			"AddJob() CreatedAt = %v, want a time between %v and %v",
			created.CreatedAt,
			beforeCreation,
			afterCreation,
		)
	}
	if created.CreatedAt.Location() != time.UTC {
		t.Errorf("AddJob() CreatedAt location = %v, want UTC", created.CreatedAt.Location())
	}

	got, found := s.GetJob(created.ID)
	if !found {
		t.Fatalf("GetJob(%d) found = false, want true", created.ID)
	}
	assertJobsEqual(t, got, created)
}

func TestGetJobNotFound(t *testing.T) {
	s := jobstore.NewStore()

	got, found := s.GetJob(404)

	if found {
		t.Fatal("GetJob() found = true, want false")
	}
	if !reflect.DeepEqual(got, job.Job{}) {
		t.Errorf("GetJob() job = %+v, want zero-value job", got)
	}
}

func TestStoresAreIndependent(t *testing.T) {
	first := jobstore.NewStore()
	second := jobstore.NewStore()

	firstJob := first.AddJob(newJobInput(time.Now().UTC().Add(time.Hour), "first-1"))
	firstSecondJob := first.AddJob(newJobInput(time.Now().UTC().Add(time.Hour), "first-2"))
	secondJob := second.AddJob(newJobInput(time.Now().UTC().Add(time.Hour), "second-1"))

	if firstJob.ID != 1 || firstSecondJob.ID != 2 {
		t.Fatalf("first store IDs = (%d, %d), want (1, 2)", firstJob.ID, firstSecondJob.ID)
	}
	if secondJob.ID != 1 {
		t.Fatalf("second store first ID = %d, want 1", secondJob.ID)
	}
	if _, found := second.GetJob(firstSecondJob.ID); found {
		t.Errorf("second store unexpectedly contains ID %d from first store", firstSecondJob.ID)
	}
}

func TestClaimNextJobClaimsEarliestDuePendingJob(t *testing.T) {
	s := jobstore.NewStore()
	now := time.Now().UTC()
	laterDue := s.AddJob(newJobInput(now.Add(-time.Minute), "later-due"))
	future := s.AddJob(newJobInput(now.Add(time.Hour), "future"))
	earliestDue := s.AddJob(newJobInput(now.Add(-2*time.Minute), "earliest-due"))

	claimed, err := s.ClaimNextJob()
	if err != nil {
		t.Fatalf("ClaimNextJob() error = %v, want nil", err)
	}
	if claimed.ID != earliestDue.ID {
		t.Errorf("ClaimNextJob() ID = %d, want earliest due ID %d", claimed.ID, earliestDue.ID)
	}
	if claimed.Status != job.StatusRunning {
		t.Errorf("ClaimNextJob() Status = %q, want %q", claimed.Status, job.StatusRunning)
	}
	if claimed.Attempts != 1 {
		t.Errorf("ClaimNextJob() Attempts = %d, want 1", claimed.Attempts)
	}

	storedClaimed := mustGetJob(t, s, earliestDue.ID)
	if storedClaimed.Status != job.StatusRunning {
		t.Errorf("stored claimed job Status = %q, want %q", storedClaimed.Status, job.StatusRunning)
	}
	if storedClaimed.Attempts != 1 {
		t.Errorf("stored claimed job Attempts = %d, want 1", storedClaimed.Attempts)
	}

	storedLaterDue := mustGetJob(t, s, laterDue.ID)
	if storedLaterDue.Status != job.StatusPending || storedLaterDue.Attempts != 0 {
		t.Errorf(
			"unclaimed due job = {Status: %q, Attempts: %d}, want {Status: %q, Attempts: 0}",
			storedLaterDue.Status,
			storedLaterDue.Attempts,
			job.StatusPending,
		)
	}

	storedFuture := mustGetJob(t, s, future.ID)
	if storedFuture.Status != job.StatusPending || storedFuture.Attempts != 0 {
		t.Errorf(
			"future job = {Status: %q, Attempts: %d}, want {Status: %q, Attempts: 0}",
			storedFuture.Status,
			storedFuture.Attempts,
			job.StatusPending,
		)
	}

	secondClaimed, err := s.ClaimNextJob()
	if err != nil {
		t.Fatalf("second ClaimNextJob() error = %v, want nil", err)
	}
	if secondClaimed.ID != laterDue.ID {
		t.Errorf("second ClaimNextJob() ID = %d, want remaining due ID %d", secondClaimed.ID, laterDue.ID)
	}
}

func TestClaimNextJobDoesNotClaimFutureJob(t *testing.T) {
	s := jobstore.NewStore()
	future := s.AddJob(newJobInput(time.Now().UTC().Add(time.Hour), "future"))

	claimed, err := s.ClaimNextJob()

	if err == nil {
		t.Fatal("ClaimNextJob() error = nil, want an error when only a future job exists")
	}
	if !reflect.DeepEqual(claimed, job.Job{}) {
		t.Errorf("ClaimNextJob() job = %+v, want zero-value job", claimed)
	}
	stored := mustGetJob(t, s, future.ID)
	if stored.Status != job.StatusPending || stored.Attempts != 0 {
		t.Errorf(
			"future job = {Status: %q, Attempts: %d}, want {Status: %q, Attempts: 0}",
			stored.Status,
			stored.Attempts,
			job.StatusPending,
		)
	}
}

func TestClaimNextJobReturnsErrorWhenNoPendingJobExists(t *testing.T) {
	t.Run("empty store", func(t *testing.T) {
		s := jobstore.NewStore()

		claimed, err := s.ClaimNextJob()

		if err == nil {
			t.Fatal("ClaimNextJob() error = nil, want an error")
		}
		if !reflect.DeepEqual(claimed, job.Job{}) {
			t.Errorf("ClaimNextJob() job = %+v, want zero-value job", claimed)
		}
	})

	t.Run("due job is already running", func(t *testing.T) {
		s := jobstore.NewStore()
		created := s.AddJob(newJobInput(time.Now().UTC().Add(-time.Minute), "due"))
		if _, err := s.ClaimNextJob(); err != nil {
			t.Fatalf("first ClaimNextJob() error = %v, want nil", err)
		}

		claimedAgain, err := s.ClaimNextJob()

		if err == nil {
			t.Fatal("second ClaimNextJob() error = nil, want an error")
		}
		if !reflect.DeepEqual(claimedAgain, job.Job{}) {
			t.Errorf("second ClaimNextJob() job = %+v, want zero-value job", claimedAgain)
		}
		stored := mustGetJob(t, s, created.ID)
		if stored.Status != job.StatusRunning || stored.Attempts != 1 {
			t.Errorf(
				"already claimed job = {Status: %q, Attempts: %d}, want {Status: %q, Attempts: 1}",
				stored.Status,
				stored.Attempts,
				job.StatusRunning,
			)
		}
	})
}

func TestCompleteJobAndFailJobFromRunning(t *testing.T) {
	tests := []struct {
		name       string
		transition func(*jobstore.Store, int) error
		wantStatus job.Status
	}{
		{
			name:       "complete running job",
			transition: func(s *jobstore.Store, id int) error { return s.CompleteJob(id) },
			wantStatus: job.StatusCompleted,
		},
		{
			name:       "fail running job",
			transition: func(s *jobstore.Store, id int) error { return s.FailJob(id) },
			wantStatus: job.StatusFailed,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := jobstore.NewStore()
			created := s.AddJob(newJobInput(time.Now().UTC().Add(-time.Minute), test.name))
			claimed, err := s.ClaimNextJob()
			if err != nil {
				t.Fatalf("ClaimNextJob() error = %v, want nil", err)
			}

			if err := test.transition(s, claimed.ID); err != nil {
				t.Fatalf("transition error = %v, want nil", err)
			}

			stored := mustGetJob(t, s, created.ID)
			if stored.Status != test.wantStatus {
				t.Errorf("job Status = %q, want %q", stored.Status, test.wantStatus)
			}
			if stored.Attempts != 1 {
				t.Errorf("job Attempts = %d, want 1", stored.Attempts)
			}
		})
	}
}

func TestCompleteJobAndFailJobRejectInvalidTransitions(t *testing.T) {
	tests := []struct {
		name          string
		initialStatus job.Status
		transition    func(*jobstore.Store, int) error
	}{
		{
			name:          "complete pending job",
			initialStatus: job.StatusPending,
			transition:    func(s *jobstore.Store, id int) error { return s.CompleteJob(id) },
		},
		{
			name:          "fail pending job",
			initialStatus: job.StatusPending,
			transition:    func(s *jobstore.Store, id int) error { return s.FailJob(id) },
		},
		{
			name:          "complete completed job",
			initialStatus: job.StatusCompleted,
			transition:    func(s *jobstore.Store, id int) error { return s.CompleteJob(id) },
		},
		{
			name:          "fail completed job",
			initialStatus: job.StatusCompleted,
			transition:    func(s *jobstore.Store, id int) error { return s.FailJob(id) },
		},
		{
			name:          "complete failed job",
			initialStatus: job.StatusFailed,
			transition:    func(s *jobstore.Store, id int) error { return s.CompleteJob(id) },
		},
		{
			name:          "fail failed job",
			initialStatus: job.StatusFailed,
			transition:    func(s *jobstore.Store, id int) error { return s.FailJob(id) },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s, id := storeWithJobInStatus(t, test.initialStatus)

			err := test.transition(s, id)

			if err == nil {
				t.Fatal("transition error = nil, want an invalid-transition error")
			}
			stored := mustGetJob(t, s, id)
			if stored.Status != test.initialStatus {
				t.Errorf("job Status after rejected transition = %q, want %q", stored.Status, test.initialStatus)
			}
		})
	}
}

func TestCompleteJobAndFailJobReturnErrorWhenJobIsNotFound(t *testing.T) {
	tests := []struct {
		name       string
		transition func(*jobstore.Store, int) error
	}{
		{
			name:       "complete",
			transition: func(s *jobstore.Store, id int) error { return s.CompleteJob(id) },
		},
		{
			name:       "fail",
			transition: func(s *jobstore.Store, id int) error { return s.FailJob(id) },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := jobstore.NewStore()

			if err := test.transition(s, 404); err == nil {
				t.Fatal("transition error = nil, want a not-found error")
			}
		})
	}
}

func TestConcurrentAddJobAssignsUniqueIDs(t *testing.T) {
	const jobCount = 500

	s := jobstore.NewStore()
	start := make(chan struct{})
	createdJobs := make(chan job.Job, jobCount)
	var wg sync.WaitGroup

	for i := 0; i < jobCount; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			createdJobs <- s.AddJob(newJobInput(
				time.Now().UTC().Add(time.Hour),
				fmt.Sprintf("job-%d", index),
			))
		}(i)
	}

	close(start)
	wg.Wait()
	close(createdJobs)

	seenIDs := make(map[int]struct{}, jobCount)
	for created := range createdJobs {
		if _, duplicate := seenIDs[created.ID]; duplicate {
			t.Errorf("AddJob() assigned duplicate ID %d", created.ID)
		}
		seenIDs[created.ID] = struct{}{}
	}

	if len(seenIDs) != jobCount {
		t.Fatalf("number of unique IDs = %d, want %d", len(seenIDs), jobCount)
	}
	for id := 1; id <= jobCount; id++ {
		if _, exists := seenIDs[id]; !exists {
			t.Errorf("expected assigned ID %d was missing", id)
		}
		if _, found := s.GetJob(id); !found {
			t.Errorf("GetJob(%d) found = false after concurrent additions", id)
		}
	}
}

func TestConcurrentClaimNextJobClaimsEachJobOnce(t *testing.T) {
	const (
		jobCount     = 100
		claimerCount = 200
	)

	s := jobstore.NewStore()
	runAt := time.Now().UTC().Add(-time.Minute)
	createdIDs := make([]int, 0, jobCount)
	for i := 0; i < jobCount; i++ {
		created := s.AddJob(newJobInput(runAt.Add(time.Duration(i)*time.Millisecond), fmt.Sprintf("job-%d", i)))
		createdIDs = append(createdIDs, created.ID)
	}

	type claimResult struct {
		claimed job.Job
		err     error
	}

	start := make(chan struct{})
	results := make(chan claimResult, claimerCount)
	var wg sync.WaitGroup
	for i := 0; i < claimerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			claimed, err := s.ClaimNextJob()
			results <- claimResult{claimed: claimed, err: err}
		}()
	}

	close(start)
	wg.Wait()
	close(results)

	successfulClaims := 0
	failedClaims := 0
	claimedIDs := make(map[int]struct{}, jobCount)
	for result := range results {
		if result.err != nil {
			failedClaims++
			continue
		}

		successfulClaims++
		if _, duplicate := claimedIDs[result.claimed.ID]; duplicate {
			t.Errorf("job ID %d was claimed more than once", result.claimed.ID)
		}
		claimedIDs[result.claimed.ID] = struct{}{}
		if result.claimed.Status != job.StatusRunning {
			t.Errorf("claimed job %d Status = %q, want %q", result.claimed.ID, result.claimed.Status, job.StatusRunning)
		}
		if result.claimed.Attempts != 1 {
			t.Errorf("claimed job %d Attempts = %d, want 1", result.claimed.ID, result.claimed.Attempts)
		}
	}

	if successfulClaims != jobCount {
		t.Errorf("successful claims = %d, want %d", successfulClaims, jobCount)
	}
	if failedClaims != claimerCount-jobCount {
		t.Errorf("failed claims = %d, want %d", failedClaims, claimerCount-jobCount)
	}
	if len(claimedIDs) != jobCount {
		t.Errorf("unique claimed IDs = %d, want %d", len(claimedIDs), jobCount)
	}

	for _, id := range createdIDs {
		if _, claimed := claimedIDs[id]; !claimed {
			t.Errorf("job ID %d was never claimed", id)
		}
		stored := mustGetJob(t, s, id)
		if stored.Status != job.StatusRunning || stored.Attempts != 1 {
			t.Errorf(
				"stored job %d = {Status: %q, Attempts: %d}, want {Status: %q, Attempts: 1}",
				id,
				stored.Status,
				stored.Attempts,
				job.StatusRunning,
			)
		}
	}

	if _, err := s.ClaimNextJob(); err == nil {
		t.Fatal("ClaimNextJob() after all jobs were claimed returned nil error, want an error")
	}
}

func newJobInput(runAt time.Time, message string) job.JobInput {
	return job.JobInput{
		Type:    job.PrintMessage,
		Payload: json.RawMessage(fmt.Sprintf(`{"message":%q}`, message)),
		RunAt:   runAt,
	}
}

func mustGetJob(t *testing.T, s *jobstore.Store, id int) job.Job {
	t.Helper()

	stored, found := s.GetJob(id)
	if !found {
		t.Fatalf("GetJob(%d) found = false, want true", id)
	}
	return stored
}

func storeWithJobInStatus(t *testing.T, status job.Status) (*jobstore.Store, int) {
	t.Helper()

	s := jobstore.NewStore()
	created := s.AddJob(newJobInput(time.Now().UTC().Add(-time.Minute), string(status)))
	if status == job.StatusPending {
		return s, created.ID
	}

	claimed, err := s.ClaimNextJob()
	if err != nil {
		t.Fatalf("ClaimNextJob() while arranging %q status returned error: %v", status, err)
	}
	if status == job.StatusRunning {
		return s, claimed.ID
	}

	switch status {
	case job.StatusCompleted:
		err = s.CompleteJob(claimed.ID)
	case job.StatusFailed:
		err = s.FailJob(claimed.ID)
	default:
		t.Fatalf("unsupported arranged status %q", status)
	}
	if err != nil {
		t.Fatalf("arranging %q status returned error: %v", status, err)
	}

	return s, claimed.ID
}

func assertJobsEqual(t *testing.T, got, want job.Job) {
	t.Helper()

	if got.ID != want.ID {
		t.Errorf("job ID = %d, want %d", got.ID, want.ID)
	}
	if got.Type != want.Type {
		t.Errorf("job Type = %q, want %q", got.Type, want.Type)
	}
	if !bytes.Equal(got.Payload, want.Payload) {
		t.Errorf("job Payload = %s, want %s", got.Payload, want.Payload)
	}
	if got.Status != want.Status {
		t.Errorf("job Status = %q, want %q", got.Status, want.Status)
	}
	if !got.RunAt.Equal(want.RunAt) {
		t.Errorf("job RunAt = %v, want %v", got.RunAt, want.RunAt)
	}
	if got.Attempts != want.Attempts {
		t.Errorf("job Attempts = %d, want %d", got.Attempts, want.Attempts)
	}
	if !got.CreatedAt.Equal(want.CreatedAt) {
		t.Errorf("job CreatedAt = %v, want %v", got.CreatedAt, want.CreatedAt)
	}
}
