package worker

import (
	"context"
	"log"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/handlers"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/store"
)

type Worker struct {
	storeRef *store.Store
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
	jobToExecute, err := w.storeRef.ClaimNextJob()

	if err != nil {
		return false
	}

	var transitionError error = nil

	if err := handlers.ExecuteHandler(jobToExecute.Type, jobToExecute.Payload); err != nil {
		transitionError = w.storeRef.FailJob(jobToExecute.ID)
		log.Printf("Job execution failed: %v -- %v", jobToExecute.Type, err)
	} else {
		transitionError = w.storeRef.CompleteJob(jobToExecute.ID)
	}
	if transitionError != nil {
		log.Printf("Error transitioning: %v -- ID: %v", transitionError.Error(), jobToExecute.ID)
	}

	return true
}

func NewWorker(jobStore *store.Store) *Worker {
	return &Worker{
		storeRef: jobStore,
	}
}
