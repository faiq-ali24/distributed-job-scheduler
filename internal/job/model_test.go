package job

import (
	"encoding/json"
	"testing"
	"time"
)

func TestIsValidJob(t *testing.T) {
	futureRunAt := time.Date(2100, time.January, 1, 0, 0, 0, 0, time.UTC)
	pastRunAt := time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
	payload := json.RawMessage(`{"message":"hello"}`)

	tests := []struct {
		name    string
		input   JobInput
		wantErr bool
	}{
		{
			name: "supported type and future run time",
			input: JobInput{
				Type:    PrintMessage,
				Payload: payload,
				RunAt:   futureRunAt,
			},
		},
		{
			name: "past run time is currently accepted",
			input: JobInput{
				Type:    PrintMessage,
				Payload: payload,
				RunAt:   pastRunAt,
			},
		},
		{
			name: "non-empty type is syntactically valid",
			input: JobInput{
				Type:    JobType("send_email"),
				Payload: payload,
				RunAt:   futureRunAt,
			},
		},
		{
			name: "missing type",
			input: JobInput{
				Payload: payload,
				RunAt:   futureRunAt,
			},
			wantErr: true,
		},
		{
			name: "whitespace-only type",
			input: JobInput{
				Type:    JobType("   "),
				Payload: payload,
				RunAt:   futureRunAt,
			},
			wantErr: true,
		},
		{
			name: "zero run time",
			input: JobInput{
				Type:    PrintMessage,
				Payload: payload,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := IsValidJob(tt.input)
			if tt.wantErr && err == nil {
				t.Fatal("IsValidJob() returned nil; want an error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("IsValidJob() returned error %v; want nil", err)
			}
		})
	}
}
