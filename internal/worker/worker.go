package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/jobdefs"
	"github.com/google/uuid"
)

type JobClaimer interface {
	ClaimNextJob(context.Context, int64) (job.Job, bool, error)
	FailJob(context.Context, uuid.UUID, uuid.UUID) error
	CompleteJob(context.Context, uuid.UUID, uuid.UUID) error
	RenewLeasedJob(context.Context, uuid.UUID, uuid.UUID, int64) error
}

type Worker struct {
	jobClaimer JobClaimer
}

func (w *Worker) Run(stopCtx context.Context) error {
	jobFound := true
	var executeJobErr error = nil
	for {
		if !jobFound || executeJobErr != nil {
			select {
			case <-time.After(EmptyQueuePolling):
			case <-stopCtx.Done():
				return nil
			}
		}
		select {
		case <-stopCtx.Done():
			return nil
		default:
			jobFound, executeJobErr = w.Execute(stopCtx)
			if errors.Is(executeJobErr, JobEndWaitErr) {
				return executeJobErr
			}
		}
	}
}

func (w *Worker) Execute(stopCtx context.Context) (bool, error) {
	jobToExecute, found, err := w.jobClaimer.ClaimNextJob(stopCtx, LeaseSeconds)

	if err != nil {
		log.Printf("error while claiming a job. cause: %v", err)
		return false, err
	}

	if !found {
		return false, nil
	}

	leaseToken := jobToExecute.LeaseToken

	executionResult := make(chan error, 1)

	jobHandlerCtx, jobHandlerCtxCncl := context.WithTimeout(stopCtx, ExecutionTimeout)
	defer jobHandlerCtxCncl()

	go func() {
		executionErr := w.executeJobHandler(jobHandlerCtx, jobToExecute)
		executionResult <- executionErr
		if executionErr != nil {
			log.Printf("Job execution failed: %v -- %v", jobToExecute.Type, executionErr)
		}
	}()

	ticker := time.NewTicker(HeartbeatIntervalSeconds * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stopCtx.Done():
			jobEndWaitErr := w.waitJobEnd(executionResult)
			return true, jobEndWaitErr

		case <-jobHandlerCtx.Done():
			jobEndWaitErr := w.waitJobEnd(executionResult)
			if errors.Is(jobHandlerCtx.Err(), context.DeadlineExceeded) && jobEndWaitErr == nil {
				if endJobErr := w.endJob(jobToExecute, leaseToken, jobHandlerCtx.Err()); endJobErr != nil {
					return true, endJobErr
				}
				return true, errors.New("job execution timed out")
			}
			return true, jobEndWaitErr

		case workerErr := <-executionResult:
			if errors.Is(jobHandlerCtx.Err(), context.DeadlineExceeded) {
				if endJobErr := w.endJob(jobToExecute, leaseToken, jobHandlerCtx.Err()); endJobErr != nil {
					return true, endJobErr
				}
				return true, errors.New("job execution timed out")
			}
			if !errors.Is(workerErr, context.Canceled) {
				if endJobErr := w.endJob(jobToExecute, leaseToken, workerErr); endJobErr != nil {
					return true, endJobErr
				}
			}
			return true, workerErr

		case <-ticker.C:
			if renewErr := w.renewJobLease(stopCtx, jobToExecute, leaseToken); renewErr != nil {
				jobHandlerCtxCncl()
				if endWaitErr := w.waitJobEnd(executionResult); endWaitErr != nil {
					return true, endWaitErr
				}
				return true, renewErr
			}
		}
	}
}

func (w *Worker) executeJobHandler(jobHandlerCtx context.Context, jobToExecute job.Job) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			stack := debug.Stack()
			err = fmt.Errorf("handler panicked: %v", recovered)
			log.Printf("handler panicked: %v\n%s", recovered, stack)
		}
	}()

	return jobdefs.Execute(jobHandlerCtx, jobToExecute.Type, jobToExecute.Payload)
}

func (w *Worker) renewJobLease(stopCtx context.Context, jobToExecute job.Job, leaseToken uuid.UUID) error {
	renewJobLeaseCtx, renewJobLeaseCtxCncl := context.WithTimeout(stopCtx, RenewLeaseTimeout)
	defer renewJobLeaseCtxCncl()

	return w.jobClaimer.RenewLeasedJob(renewJobLeaseCtx, jobToExecute.ID, leaseToken, LeaseSeconds)
}

func (w *Worker) waitJobEnd(executionEnded <-chan error) error {
	shutdownCtx, shutdownCtxCncl := context.WithTimeout(context.Background(), HandlerShutdownTimeout)
	defer shutdownCtxCncl()
	select {
	case <-executionEnded:
	case <-shutdownCtx.Done():
		return JobEndWaitErr
	}
	return nil
}

func (w *Worker) endJob(jobToExecute job.Job, leaseToken uuid.UUID, workerErr error) error {
	var transitionError error = nil
	transitionCtx, transitionCtxDone := context.WithTimeout(
		context.Background(), TransitionTimeout,
	)
	defer transitionCtxDone()
	if workerErr != nil {
		transitionError = w.jobClaimer.FailJob(transitionCtx, jobToExecute.ID, leaseToken)
	} else {
		transitionError = w.jobClaimer.CompleteJob(transitionCtx, jobToExecute.ID, leaseToken)
	}
	if transitionError != nil {
		log.Printf("Error transitioning: %v -- ID: %v", transitionError.Error(), jobToExecute.ID)
	}
	return transitionError
}

func NewWorker(jobClaimer JobClaimer) *Worker {
	return &Worker{
		jobClaimer: jobClaimer,
	}
}
