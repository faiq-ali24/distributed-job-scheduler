package handlers

import (
	"encoding/json"
	"errors"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

func IsValidPayload(jobType job.JobType, payload json.RawMessage) error {
	switch jobType {
	case job.PrintMessage:
		var parsedPayload PrintMessagePayload
		if err := json.Unmarshal(payload, &parsedPayload); err != nil {
			return errors.New("Invalid payload")
		}

		if err := IsValidPrintMessagePayload(parsedPayload); err != nil {
			return errors.New("Invalid payload")
		}
	default:
		return errors.New("Invalid job type")
	}
	return nil
}
