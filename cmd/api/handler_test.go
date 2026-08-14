package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/application"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	store "github.com/faiq-ali24/distributed-job-scheduler/internal/store/memory"
)

type apiTestSystem struct {
	mux      *http.ServeMux
	jobStore *store.Store
}

func newAPITestSystem() apiTestSystem {
	jobStore := store.NewStore()
	jobService := application.NewJobService(jobStore)
	handler := NewHandler(jobService)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", handler.createJob)
	mux.HandleFunc("GET /jobs/{id}", handler.getJob)

	return apiTestSystem{mux: mux, jobStore: jobStore}
}

func performAPIRequest(mux http.Handler, method string, target string, body []byte) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, bytes.NewReader(body))
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	return response
}

func validCreateRequestBody(t *testing.T, message string, runAt time.Time) []byte {
	t.Helper()

	body, err := json.Marshal(CreateJobRequest{
		Type:    job.PrintMessage,
		Payload: json.RawMessage(`{"message":` + strconvQuote(message) + `}`),
		RunAt:   runAt,
	})
	if err != nil {
		t.Fatalf("marshal create-job request: %v", err)
	}

	return body
}

func strconvQuote(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func createJobThroughAPI(t *testing.T, system apiTestSystem, message string, runAt time.Time) CreateJobResponse {
	t.Helper()

	response := performAPIRequest(system.mux, http.MethodPost, "/jobs", validCreateRequestBody(t, message, runAt))
	if response.Code != http.StatusCreated {
		t.Fatalf("POST /jobs status = %d, want %d; body = %q", response.Code, http.StatusCreated, response.Body.String())
	}
	if contentType := response.Header().Get("Content-Type"); contentType != "application/json" {
		t.Errorf("POST /jobs Content-Type = %q, want application/json", contentType)
	}

	var created CreateJobResponse
	if err := json.NewDecoder(response.Body).Decode(&created); err != nil {
		t.Fatalf("decode create-job response: %v", err)
	}
	return created
}

func TestCreateAndGetJob(t *testing.T) {
	system := newAPITestSystem()
	runAt := time.Date(2030, time.August, 5, 12, 30, 0, 0, time.FixedZone("UTC+5", 5*60*60))
	payload := json.RawMessage(`{"message":"hello scheduler"}`)
	body, err := json.Marshal(CreateJobRequest{Type: job.PrintMessage, Payload: payload, RunAt: runAt})
	if err != nil {
		t.Fatalf("marshal create-job request: %v", err)
	}

	createResponse := performAPIRequest(system.mux, http.MethodPost, "/jobs", body)
	if createResponse.Code != http.StatusCreated {
		t.Fatalf("POST /jobs status = %d, want %d; body = %q", createResponse.Code, http.StatusCreated, createResponse.Body.String())
	}
	var created CreateJobResponse
	if err := json.NewDecoder(createResponse.Body).Decode(&created); err != nil {
		t.Fatalf("decode create-job response: %v", err)
	}
	if created.ID != 1 {
		t.Errorf("created ID = %d, want 1", created.ID)
	}

	getResponse := performAPIRequest(system.mux, http.MethodGet, "/jobs/1", nil)
	if getResponse.Code != http.StatusOK {
		t.Fatalf("GET /jobs/1 status = %d, want %d; body = %q", getResponse.Code, http.StatusOK, getResponse.Body.String())
	}
	if contentType := getResponse.Header().Get("Content-Type"); contentType != "application/json" {
		t.Errorf("GET /jobs/1 Content-Type = %q, want application/json", contentType)
	}

	var got GetJobResponse
	if err := json.NewDecoder(getResponse.Body).Decode(&got); err != nil {
		t.Fatalf("decode get-job response: %v", err)
	}
	if got.ID != 1 {
		t.Errorf("job ID = %d, want 1", got.ID)
	}
	if got.Type != job.PrintMessage {
		t.Errorf("job type = %q, want %q", got.Type, job.PrintMessage)
	}
	if got.Status != job.StatusPending {
		t.Errorf("job status = %q, want %q", got.Status, job.StatusPending)
	}
	if !bytes.Equal(got.Payload, payload) {
		t.Errorf("job payload = %s, want %s", got.Payload, payload)
	}
	if !got.RunAt.Equal(runAt) {
		t.Errorf("job run_at = %v, want %v", got.RunAt, runAt)
	}
}

func TestCreateJobAssignsSequentialIDs(t *testing.T) {
	system := newAPITestSystem()
	runAt := time.Now().UTC().Add(time.Hour)

	first := createJobThroughAPI(t, system, "first", runAt)
	second := createJobThroughAPI(t, system, "second", runAt)

	if first.ID != 1 || second.ID != 2 {
		t.Errorf("created IDs = (%d, %d), want (1, 2)", first.ID, second.ID)
	}
}

func TestCreateJobRejectsInvalidRequests(t *testing.T) {
	runAt := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	tests := []struct {
		name string
		body string
	}{
		{name: "malformed JSON", body: "{"},
		{name: "unknown top-level field", body: `{"type":"print_message","payload":{"message":"hello"},"run_at":"` + runAt + `","extra":true}`},
		{name: "missing type", body: `{"payload":{"message":"hello"},"run_at":"` + runAt + `"}`},
		{name: "whitespace type", body: `{"type":"   ","payload":{"message":"hello"},"run_at":"` + runAt + `"}`},
		{name: "unregistered type", body: `{"type":"send_email","payload":{"message":"hello"},"run_at":"` + runAt + `"}`},
		{name: "missing payload", body: `{"type":"print_message","run_at":"` + runAt + `"}`},
		{name: "null payload", body: `{"type":"print_message","payload":null,"run_at":"` + runAt + `"}`},
		{name: "blank message", body: `{"type":"print_message","payload":{"message":"   "},"run_at":"` + runAt + `"}`},
		{name: "wrong message type", body: `{"type":"print_message","payload":{"message":42},"run_at":"` + runAt + `"}`},
		{name: "missing run_at", body: `{"type":"print_message","payload":{"message":"hello"}}`},
		{name: "malformed run_at", body: `{"type":"print_message","payload":{"message":"hello"},"run_at":"tomorrow"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := performAPIRequest(newAPITestSystem().mux, http.MethodPost, "/jobs", []byte(tt.body))
			if response.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want %d; body = %q", response.Code, http.StatusBadRequest, response.Body.String())
			}
		})
	}
}

func TestRejectedCreateDoesNotConsumeID(t *testing.T) {
	system := newAPITestSystem()
	invalid := performAPIRequest(system.mux, http.MethodPost, "/jobs", []byte(`{"type":"send_email"}`))
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("invalid request status = %d, want %d", invalid.Code, http.StatusBadRequest)
	}

	created := createJobThroughAPI(t, system, "first valid job", time.Now().UTC().Add(time.Hour))
	if created.ID != 1 {
		t.Errorf("first valid job ID = %d, want 1", created.ID)
	}
}

func TestGetJobErrors(t *testing.T) {
	system := newAPITestSystem()

	tests := []struct {
		name       string
		target     string
		wantStatus int
	}{
		{name: "malformed ID", target: "/jobs/not-a-number", wantStatus: http.StatusBadRequest},
		{name: "missing job", target: "/jobs/999", wantStatus: http.StatusNotFound},
		{name: "negative missing job", target: "/jobs/-1", wantStatus: http.StatusNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := performAPIRequest(system.mux, http.MethodGet, tt.target, nil)
			if response.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d; body = %q", response.Code, tt.wantStatus, response.Body.String())
			}
		})
	}
}

func TestGetJobReflectsCurrentStatus(t *testing.T) {
	system := newAPITestSystem()
	created := createJobThroughAPI(t, system, "due job", time.Now().UTC().Add(-time.Minute))

	claimed, err := system.jobStore.ClaimNextJob()
	if err != nil {
		t.Fatalf("ClaimNextJob() error = %v; want nil", err)
	}
	if claimed.ID != created.ID {
		t.Fatalf("claimed ID = %d, want %d", claimed.ID, created.ID)
	}

	response := performAPIRequest(system.mux, http.MethodGet, "/jobs/1", nil)
	if response.Code != http.StatusOK {
		t.Fatalf("GET /jobs/1 status = %d, want %d", response.Code, http.StatusOK)
	}
	var got GetJobResponse
	if err := json.NewDecoder(response.Body).Decode(&got); err != nil {
		t.Fatalf("decode get-job response: %v", err)
	}
	if got.Status != job.StatusRunning {
		t.Errorf("job status = %q, want %q", got.Status, job.StatusRunning)
	}
}

func TestJobRoutesRejectWrongMethods(t *testing.T) {
	system := newAPITestSystem()
	tests := []struct {
		method string
		target string
	}{
		{method: http.MethodGet, target: "/jobs"},
		{method: http.MethodPost, target: "/jobs/1"},
	}

	for _, tt := range tests {
		response := performAPIRequest(system.mux, tt.method, tt.target, nil)
		if response.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s status = %d, want %d", tt.method, tt.target, response.Code, http.StatusMethodNotAllowed)
		}
	}
}
