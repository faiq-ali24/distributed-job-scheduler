package jobdefs

import (
	"encoding/json"
	"errors"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

type JobDefinition struct {
	Validate func(json.RawMessage) error
	Execute  func(json.RawMessage) error
}

func getJobDefinition(jobType job.JobType) (JobDefinition, error) {
	definition, exists := jobdefs[jobType]

	if !exists {
		return JobDefinition{}, errors.New("Invalid Job Type")
	}

	return definition, nil
}

var jobdefs map[job.JobType]JobDefinition = map[job.JobType]JobDefinition{
	job.PrintMessage: PrintMessageJob,
}

func Execute(handlerName job.JobType, payload json.RawMessage) error {
	definition, err := getJobDefinition(handlerName)

	if err != nil {
		return err
	}

	return definition.Execute(payload)
}

func ValidatePayload(handlerName job.JobType, payload json.RawMessage) error {
	definition, err := getJobDefinition(handlerName)

	if err != nil {
		return err
	}

	return definition.Validate(payload)
}
