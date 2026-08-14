package jobdefs

import (
	"encoding/json"
	"testing"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

func TestGetJobDefinition(t *testing.T) {
	t.Run("registered job type", func(t *testing.T) {
		definition, err := getJobDefinition(job.PrintMessage)
		if err != nil {
			t.Fatalf("getJobDefinition() returned error %v; want nil", err)
		}
		if definition.Validate == nil {
			t.Error("getJobDefinition() returned a definition without a validator")
		}
		if definition.Execute == nil {
			t.Error("getJobDefinition() returned a definition without an executor")
		}
	})

	t.Run("unregistered job type", func(t *testing.T) {
		definition, err := getJobDefinition(job.JobType("send_email"))
		if err == nil {
			t.Fatal("getJobDefinition() returned nil; want an error")
		}
		if definition.Validate != nil || definition.Execute != nil {
			t.Error("getJobDefinition() returned a non-empty definition for an unknown type")
		}
	})
}

func TestValidatePayload(t *testing.T) {
	tests := []struct {
		name    string
		jobType job.JobType
		payload json.RawMessage
		wantErr bool
	}{
		{
			name:    "valid print message payload",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`{"message":"hello"}`),
		},
		{
			name:    "extra payload fields are currently accepted",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`{"message":"hello","unexpected":true}`),
		},
		{
			name:    "empty message",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`{"message":""}`),
			wantErr: true,
		},
		{
			name:    "whitespace-only message",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`{"message":"  \t\n  "}`),
			wantErr: true,
		},
		{
			name:    "missing message",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`{}`),
			wantErr: true,
		},
		{
			name:    "null payload",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`null`),
			wantErr: true,
		},
		{
			name:    "malformed JSON",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`{"message":`),
			wantErr: true,
		},
		{
			name:    "message has wrong type",
			jobType: job.PrintMessage,
			payload: json.RawMessage(`{"message":42}`),
			wantErr: true,
		},
		{
			name:    "unknown job type",
			jobType: job.JobType("send_email"),
			payload: json.RawMessage(`{"message":"hello"}`),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidatePayload(tt.jobType, tt.payload)
			if tt.wantErr && err == nil {
				t.Fatal("ValidatePayload() returned nil; want an error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("ValidatePayload() returned error %v; want nil", err)
			}
		})
	}
}
