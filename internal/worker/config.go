package worker

import "time"

const (
	LeaseSeconds             = 60
	HeartbeatIntervalSeconds = LeaseSeconds / 3
	ExecutionTimeout         = 5 * time.Minute
	HandlerShutdownTimeout   = 5 * time.Second
	TransitionTimeout        = 5 * time.Second
	EmptyQueuePolling        = 2 * time.Second
	RenewLeaseTimeout        = 5 * time.Second
)
