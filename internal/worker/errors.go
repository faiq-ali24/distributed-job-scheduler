package worker

import "errors"

var (
	JobEndWaitErr = errors.New("the handler did not stop within the shutdown grace period")
)
