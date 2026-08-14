package job

import "testing"

func TestIsValidStatus(t *testing.T) {
	tests := []struct {
		name   string
		status Status
		want   bool
	}{
		{name: "pending", status: StatusPending, want: true},
		{name: "running", status: StatusRunning, want: true},
		{name: "completed", status: StatusCompleted, want: true},
		{name: "failed", status: StatusFailed, want: true},
		{name: "empty", status: Status(""), want: false},
		{name: "unknown", status: Status("Cancelled"), want: false},
		{name: "status values are case sensitive", status: Status("pending"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsValidStatus(tt.status); got != tt.want {
				t.Errorf("IsValidStatus(%q) = %t; want %t", tt.status, got, tt.want)
			}
		})
	}
}

func TestIsValidNextStatus(t *testing.T) {
	tests := []struct {
		name    string
		current Status
		next    Status
		want    bool
	}{
		{name: "pending to running", current: StatusPending, next: StatusRunning, want: true},
		{name: "running to completed", current: StatusRunning, next: StatusCompleted, want: true},
		{name: "running to failed", current: StatusRunning, next: StatusFailed, want: true},
		{name: "pending to completed", current: StatusPending, next: StatusCompleted, want: false},
		{name: "pending to failed", current: StatusPending, next: StatusFailed, want: false},
		{name: "pending to pending", current: StatusPending, next: StatusPending, want: false},
		{name: "running to pending", current: StatusRunning, next: StatusPending, want: false},
		{name: "running to running", current: StatusRunning, next: StatusRunning, want: false},
		{name: "completed is terminal", current: StatusCompleted, next: StatusRunning, want: false},
		{name: "failed is terminal", current: StatusFailed, next: StatusRunning, want: false},
		{name: "unknown current status", current: Status("Unknown"), next: StatusRunning, want: false},
		{name: "unknown next status", current: StatusRunning, next: Status("Unknown"), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsValidNextStatus(tt.current, tt.next); got != tt.want {
				t.Errorf("IsValidNextStatus(%q, %q) = %t; want %t", tt.current, tt.next, got, tt.want)
			}
		})
	}
}
