package scheduler

import "errors"

var (
	ErrSchedulerStopped = errors.New("scheduler is stopped")
	ErrQueueFull        = errors.New("task queue is full")
	ErrInvalidConfig    = errors.New("invalid configuration")
	ErrTaskTimeout      = errors.New("task execution timeout")
)
