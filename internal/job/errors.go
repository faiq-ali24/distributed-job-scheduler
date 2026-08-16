package job

import "errors"

var (
	ErrTransitionRejected = errors.New("completion/failure transition was rejected because the job was missing or not Running")
	ErrRenewLeaseLost     = errors.New("job lease is no longer held by this worker")
)
