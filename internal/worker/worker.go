package worker

import (
	"context"
	"log"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/jobdefs"
)

type JobClaimer interface {
	ClaimNextJob() (job.Job, error)
	FailJob(id int) error
	CompleteJob(id int) error
}

type Worker struct {
	jobClaimer JobClaimer
}

func (w *Worker) Run(stopCtx context.Context) {
	jobFound := true
	for {
		if !jobFound {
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
			jobFound = w.ExecuteJob()
		}
	}
}

func (w *Worker) ExecuteJob() bool {
	jobToExecute, err := w.jobClaimer.ClaimNextJob()

	if err != nil {
		return false
	}

	var transitionError error = nil

	if err := jobdefs.Execute(jobToExecute.Type, jobToExecute.Payload); err != nil {
		transitionError = w.jobClaimer.FailJob(jobToExecute.ID)
		log.Printf("Job execution failed: %v -- %v", jobToExecute.Type, err)
	} else {
		transitionError = w.jobClaimer.CompleteJob(jobToExecute.ID)
	}
	if transitionError != nil {
		log.Printf("Error transitioning: %v -- ID: %v", transitionError.Error(), jobToExecute.ID)
	}

	return true
}

func NewWorker(jobClaimer JobClaimer) *Worker {
	return &Worker{
		jobClaimer: jobClaimer,
	}
}
