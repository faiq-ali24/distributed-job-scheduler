package jobdefs

import (
	"bytes"
	"encoding/json"
	"log"
	"testing"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
)

func captureLog(t *testing.T, action func()) string {
	t.Helper()

	logger := log.Default()
	previousOutput := logger.Writer()
	previousFlags := logger.Flags()
	previousPrefix := logger.Prefix()

	var output bytes.Buffer
	logger.SetOutput(&output)
	logger.SetFlags(0)
	logger.SetPrefix("")

	defer func() {
		logger.SetOutput(previousOutput)
		logger.SetFlags(previousFlags)
		logger.SetPrefix(previousPrefix)
	}()

	action()
	return output.String()
}

func TestExecutePrintMessage(t *testing.T) {
	tests := []struct {
		name       string
		jobType    job.JobType
		payload    json.RawMessage
		wantErr    bool
		wantOutput string
	}{
		{
			name:       "valid payload",
			jobType:    job.PrintMessage,
			payload:    json.RawMessage(`{"message":"hello from a job"}`),
			wantOutput: "hello from a job\n",
		},
		{
			name:       "extra payload fields are currently accepted",
			jobType:    job.PrintMessage,
			payload:    json.RawMessage(`{"message":"hello","unexpected":true}`),
			wantOutput: "hello\n",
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
			payload: json.RawMessage(`{"message":" \t "}`),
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
			var gotErr error
			gotOutput := captureLog(t, func() {
				gotErr = Execute(tt.jobType, tt.payload)
			})

			if tt.wantErr && gotErr == nil {
				t.Fatal("Execute() returned nil; want an error")
			}
			if !tt.wantErr && gotErr != nil {
				t.Fatalf("Execute() returned error %v; want nil", gotErr)
			}
			if gotOutput != tt.wantOutput {
				t.Errorf("Execute() logged %q; want %q", gotOutput, tt.wantOutput)
			}
		})
	}
}

func TestPrintMessageLogsMessage(t *testing.T) {
	got := captureLog(t, func() {
		PrintMessage("direct message")
	})

	if want := "direct message\n"; got != want {
		t.Errorf("PrintMessage() logged %q; want %q", got, want)
	}
}
