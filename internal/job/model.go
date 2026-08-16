package job

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Job struct {
	ID             uuid.UUID       `json:"id"`
	Type           JobType         `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	RunAt          time.Time       `json:"run_at"`
	Attempts       int             `json:"attempts"`
	CreatedAt      time.Time       `json:"created_at"`
	LeaseToken     uuid.UUID       `json:"lease_token"`
	LeaseExpiresAt time.Time       `json:"lease_expires_at"`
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
	if strings.TrimSpace(string(jobType)) == "" {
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

func IsValidNextStatus(currentStatus Status, nextStatus Status) bool {
	switch currentStatus {
	case StatusPending:
		return nextStatus == StatusRunning
	case StatusRunning:
		return nextStatus == StatusCompleted || nextStatus == StatusFailed
	}

	return false
}
