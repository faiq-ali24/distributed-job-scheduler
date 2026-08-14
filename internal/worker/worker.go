package worker

import (
	"context"
	"log"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/jobdefs"
	"github.com/google/uuid"
)

type JobClaimer interface {
	ClaimNextJob(context.Context) (job.Job, bool, error)
	FailJob(context.Context, uuid.UUID) error
	CompleteJob(context.Context, uuid.UUID) error
}

type Worker struct {
	jobClaimer JobClaimer
}

func (w *Worker) Run(stopCtx context.Context) {
	jobFound := true
	var executeJobErr error = nil
	for {
		if !jobFound || executeJobErr != nil {
			select {
			case <-time.After(2 * time.Second):
			case <-stopCtx.Done():
				return
			}
		}
		select {
		case <-stopCtx.Done():
			return
		default:
			jobFound, executeJobErr = w.ExecuteJob(stopCtx)
		}
	}
}

func (w *Worker) ExecuteJob(stopCtx context.Context) (bool, error) {
	jobToExecute, found, err := w.jobClaimer.ClaimNextJob(stopCtx)

	if err != nil {
		log.Printf("error while claiming a job. cause: %v", err)
		return false, err
	}

	if !found {
		return false, nil
	}

	err = jobdefs.Execute(jobToExecute.Type, jobToExecute.Payload)

	var transitionError error = nil
	transitionCtx, transitionCtxDone := context.WithTimeout(
		context.Background(), 5*time.Second,
	)
	defer transitionCtxDone()
	if err != nil {
		transitionError = w.jobClaimer.FailJob(transitionCtx, jobToExecute.ID)
		log.Printf("Job execution failed: %v -- %v", jobToExecute.Type, err)
	} else {
		transitionError = w.jobClaimer.CompleteJob(transitionCtx, jobToExecute.ID)
	}
	if transitionError != nil {
		log.Printf("Error transitioning: %v -- ID: %v", transitionError.Error(), jobToExecute.ID)
		return true, transitionError
	}

	return true, nil
}

func NewWorker(jobClaimer JobClaimer) *Worker {
	return &Worker{
		jobClaimer: jobClaimer,
	}
}
