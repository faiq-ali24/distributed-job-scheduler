package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

type fakeJobClaimer struct {
	mu sync.Mutex

	jobToClaim  job.Job
	claimErr    error
	claimCalls  int
	completeIDs []int
	failIDs     []int

	claimCalled chan struct{}
	claimOnce   sync.Once
}

func (f *fakeJobClaimer) ClaimNextJob() (job.Job, error) {
	f.mu.Lock()
	f.claimCalls++
	jobToClaim := f.jobToClaim
	claimErr := f.claimErr
	f.mu.Unlock()

	if f.claimCalled != nil {
		f.claimOnce.Do(func() {
			close(f.claimCalled)
		})
	}

	return jobToClaim, claimErr
}

func (f *fakeJobClaimer) CompleteJob(id int) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.completeIDs = append(f.completeIDs, id)
	return nil
}

func (f *fakeJobClaimer) FailJob(id int) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.failIDs = append(f.failIDs, id)
	return nil
}

func (f *fakeJobClaimer) calls() (int, []int, []int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	completeIDs := append([]int(nil), f.completeIDs...)
	failIDs := append([]int(nil), f.failIDs...)
	return f.claimCalls, completeIDs, failIDs
}

func TestExecuteJobReturnsFalseWhenNoJobIsAvailable(t *testing.T) {
	jobClaimer := &fakeJobClaimer{claimErr: errors.New("no job available")}
	worker := NewWorker(jobClaimer)

	jobFound := worker.ExecuteJob()

	if jobFound {
		t.Fatal("ExecuteJob() = true, want false when claiming a job fails")
	}

	claimCalls, completeIDs, failIDs := jobClaimer.calls()
	if claimCalls != 1 {
		t.Errorf("ClaimNextJob() calls = %d, want 1", claimCalls)
	}
	if len(completeIDs) != 0 {
		t.Errorf("CompleteJob() IDs = %v, want no calls", completeIDs)
	}
	if len(failIDs) != 0 {
		t.Errorf("FailJob() IDs = %v, want no calls", failIDs)
	}
}

func TestExecuteJobCompletesSuccessfulJob(t *testing.T) {
	const jobID = 42
	jobClaimer := &fakeJobClaimer{
		jobToClaim: job.Job{
			ID:      jobID,
			Type:    job.PrintMessage,
			Payload: json.RawMessage(`{"message":"worker test"}`),
		},
	}
	worker := NewWorker(jobClaimer)

	jobFound := worker.ExecuteJob()

	if !jobFound {
		t.Fatal("ExecuteJob() = false, want true for a claimed job")
	}

	_, completeIDs, failIDs := jobClaimer.calls()
	if len(completeIDs) != 1 || completeIDs[0] != jobID {
		t.Errorf("CompleteJob() IDs = %v, want [%d]", completeIDs, jobID)
	}
	if len(failIDs) != 0 {
		t.Errorf("FailJob() IDs = %v, want no calls", failIDs)
	}
}

func TestExecuteJobFailsJobWithInvalidPayload(t *testing.T) {
	const jobID = 73
	jobClaimer := &fakeJobClaimer{
		jobToClaim: job.Job{
			ID:      jobID,
			Type:    job.PrintMessage,
			Payload: json.RawMessage(`{"message":""}`),
		},
	}
	worker := NewWorker(jobClaimer)

	jobFound := worker.ExecuteJob()

	if !jobFound {
		t.Fatal("ExecuteJob() = false, want true for a claimed job whose execution fails")
	}

	_, completeIDs, failIDs := jobClaimer.calls()
	if len(failIDs) != 1 || failIDs[0] != jobID {
		t.Errorf("FailJob() IDs = %v, want [%d]", failIDs, jobID)
	}
	if len(completeIDs) != 0 {
		t.Errorf("CompleteJob() IDs = %v, want no calls", completeIDs)
	}
}

func TestRunReturnsWhenContextIsAlreadyCanceled(t *testing.T) {
	jobClaimer := &fakeJobClaimer{}
	worker := NewWorker(jobClaimer)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() {
		worker.Run(ctx)
		close(done)
	}()

	waitForWorkerToStop(t, done)

	claimCalls, _, _ := jobClaimer.calls()
	if claimCalls != 0 {
		t.Errorf("ClaimNextJob() calls = %d, want 0 for an already-canceled context", claimCalls)
	}
}

func TestRunReturnsWhenCanceledWhileIdle(t *testing.T) {
	claimCalled := make(chan struct{})
	jobClaimer := &fakeJobClaimer{
		claimErr:    errors.New("no job available"),
		claimCalled: claimCalled,
	}
	worker := NewWorker(jobClaimer)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		worker.Run(ctx)
		close(done)
	}()

	select {
	case <-claimCalled:
	case <-time.After(time.Second):
		t.Fatal("worker did not attempt to claim a job")
	}

	cancel()
	waitForWorkerToStop(t, done)

	claimCalls, completeIDs, failIDs := jobClaimer.calls()
	if claimCalls != 1 {
		t.Errorf("ClaimNextJob() calls = %d, want 1", claimCalls)
	}
	if len(completeIDs) != 0 {
		t.Errorf("CompleteJob() IDs = %v, want no calls", completeIDs)
	}
	if len(failIDs) != 0 {
		t.Errorf("FailJob() IDs = %v, want no calls", failIDs)
	}
}

func waitForWorkerToStop(t *testing.T, done <-chan struct{}) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after context cancellation")
	}
}
