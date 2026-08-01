package job

import (
	"encoding/json"
	"errors"
	"time"
)

type Job struct {
	ID        int
	Type      JobType
	Payload   json.RawMessage
	Status    Status
	RunAt     time.Time
	Attempts  int
	CreatedAt time.Time
}

type JobInput struct {
	Payload json.RawMessage
	Type    JobType
	RunAt   time.Time
}

type JobType string

const (
	PrintMessage JobType = "print_message"
)

func IsValidJob(job JobInput) error {
	if err := isValidType(job.Type); err != nil {
		return err
	}

	if err := isValidRunAt(job.RunAt); err != nil {
		return err
	}

	return nil
}

func isValidType(jobType JobType) error {
	if jobType != PrintMessage {
		return errors.New("Invalid job type")
	}

	return nil
}

func isValidRunAt(runAt time.Time) error {
	if runAt.IsZero() {
		return errors.New("Invalid run at")
	}
	return nil
}
