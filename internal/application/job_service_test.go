package application

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

type fakeJobRepository struct {
	addCalls   int
	addedInput job.JobInput
	addResult  job.Job
	getCalls   []int
	getResult  job.Job
	getFound   bool
}

func (repository *fakeJobRepository) AddJob(input job.JobInput) job.Job {
	repository.addCalls++
	repository.addedInput = input
	return repository.addResult
}

func (repository *fakeJobRepository) GetJob(id int) (job.Job, bool) {
	repository.getCalls = append(repository.getCalls, id)
	return repository.getResult, repository.getFound
}

func validJobInput() job.JobInput {
	return job.JobInput{
		Type:    job.PrintMessage,
		Payload: json.RawMessage(`{"message":"hello"}`),
		RunAt:   time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC),
	}
}

func TestValidateAndCreateJobAddsValidJob(t *testing.T) {
	input := validJobInput()
	want := job.Job{
		ID:        17,
		Type:      input.Type,
		Payload:   input.Payload,
		Status:    job.StatusPending,
		RunAt:     input.RunAt,
		CreatedAt: time.Date(2029, time.December, 1, 0, 0, 0, 0, time.UTC),
	}
	repository := &fakeJobRepository{addResult: want}
	service := NewJobService(repository)

	got, err := service.ValidateAndCreateJob(input)
	if err != nil {
		t.Fatalf("ValidateAndCreateJob() error = %v; want nil", err)
	}

	if repository.addCalls != 1 {
		t.Errorf("AddJob() calls = %d; want 1", repository.addCalls)
	}
	if repository.addedInput.Type != input.Type || !bytes.Equal(repository.addedInput.Payload, input.Payload) || !repository.addedInput.RunAt.Equal(input.RunAt) {
		t.Errorf("AddJob() input = %+v; want %+v", repository.addedInput, input)
	}
	if got.ID != want.ID || got.Status != want.Status || got.Type != want.Type || !bytes.Equal(got.Payload, want.Payload) || !got.RunAt.Equal(want.RunAt) || !got.CreatedAt.Equal(want.CreatedAt) {
		t.Errorf("created job = %+v; want %+v", got, want)
	}
}

func TestValidateAndCreateJobRejectsInvalidInputWithoutAdding(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*job.JobInput)
	}{
		{
			name: "missing type",
			modify: func(input *job.JobInput) {
				input.Type = ""
			},
		},
		{
			name: "whitespace type",
			modify: func(input *job.JobInput) {
				input.Type = "   "
			},
		},
		{
			name: "unregistered type",
			modify: func(input *job.JobInput) {
				input.Type = job.JobType("send_email")
			},
		},
		{
			name: "zero run time",
			modify: func(input *job.JobInput) {
				input.RunAt = time.Time{}
			},
		},
		{
			name: "nil payload",
			modify: func(input *job.JobInput) {
				input.Payload = nil
			},
		},
		{
			name: "malformed payload",
			modify: func(input *job.JobInput) {
				input.Payload = json.RawMessage(`{"message":`)
			},
		},
		{
			name: "missing message",
			modify: func(input *job.JobInput) {
				input.Payload = json.RawMessage(`{}`)
			},
		},
		{
			name: "blank message",
			modify: func(input *job.JobInput) {
				input.Payload = json.RawMessage(`{"message":"   "}`)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := validJobInput()
			tt.modify(&input)
			repository := &fakeJobRepository{}
			service := NewJobService(repository)

			created, err := service.ValidateAndCreateJob(input)
			if err == nil {
				t.Fatal("ValidateAndCreateJob() error = nil; want an error")
			}
			if repository.addCalls != 0 {
				t.Errorf("AddJob() calls = %d; want 0", repository.addCalls)
			}
			assertZeroJob(t, created)
		})
	}
}

func TestGetJobDelegatesToRepository(t *testing.T) {
	want := job.Job{ID: 42, Type: job.PrintMessage, Status: job.StatusRunning}
	repository := &fakeJobRepository{getResult: want, getFound: true}
	service := NewJobService(repository)

	got, found := service.GetJob(42)

	if !found {
		t.Fatal("GetJob() found = false; want true")
	}
	if len(repository.getCalls) != 1 || repository.getCalls[0] != 42 {
		t.Errorf("GetJob() repository calls = %v; want [42]", repository.getCalls)
	}
	if got.ID != want.ID || got.Type != want.Type || got.Status != want.Status {
		t.Errorf("GetJob() = %+v; want %+v", got, want)
	}
}

func TestGetJobReturnsNotFound(t *testing.T) {
	repository := &fakeJobRepository{}
	service := NewJobService(repository)

	got, found := service.GetJob(999)

	if found {
		t.Fatal("GetJob() found = true; want false")
	}
	assertZeroJob(t, got)
}

func assertZeroJob(t *testing.T, got job.Job) {
	t.Helper()

	if got.ID != 0 || got.Type != "" || got.Payload != nil || got.Status != "" || !got.RunAt.IsZero() || got.Attempts != 0 || !got.CreatedAt.IsZero() {
		t.Errorf("job = %+v; want zero value", got)
	}
}
