package handlers

import (
	"encoding/json"
	"errors"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

type jobHandlers func(payload json.RawMessage) error

var handlers map[job.JobType]jobHandlers = map[job.JobType]jobHandlers{
	job.PrintMessage: PrintMessageHandler,
}

func ExecuteHandler(handlerName job.JobType, payload json.RawMessage) error {
	handler, exists := handlers[handlerName]

	if !exists {
		return errors.New("Invalid Job Type")
	}

	if err := handler(payload); err != nil {
		return err
	}

	return nil
}
