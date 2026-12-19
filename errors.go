package pathway

import (
	"errors"
	"time"
)

var (
	// ErrInvalidPipeline is returned when a pipeline fails pre-flight validation.
	ErrInvalidPipeline = errors.New("pathway: invalid pipeline")
	// ErrAlreadyRun is returned when Pipeline.Run is called more than once.
	ErrAlreadyRun = errors.New("pathway: pipeline already run")
	// ErrDrainTimeout is returned when graceful shutdown exceeds DrainTimeout.
	ErrDrainTimeout = errors.New("pathway: drain timeout exceeded")
)

type retryableError struct {
	err error
}

func (e *retryableError) Error() string { return e.err.Error() }
func (e *retryableError) Unwrap() error { return e.err }

type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Retryable marks err as a transient failure eligible for stage retry and backoff.
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return &retryableError{err: err}
}

// Permanent marks err as a non-retryable poison pill routed directly to the stage DLQ.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

func isRetryable(err error) bool {
	var target *retryableError
	return errors.As(err, &target)
}

func isPermanent(err error) bool {
	var target *permanentError
	return errors.As(err, &target)
}

// BackoffFunc computes the sleep duration before a retry attempt (1-based).
type BackoffFunc func(attempt int) time.Duration

// ConstantBackoff returns a BackoffFunc that always waits d.
func ConstantBackoff(d time.Duration) BackoffFunc {
	if d < 0 {
		d = 0
	}
	return func(int) time.Duration { return d }
}

// ExponentialBackoff doubles initial on each retry attempt, capped at max.
func ExponentialBackoff(initial, max time.Duration) BackoffFunc {
	if initial <= 0 {
		initial = time.Millisecond
	}
	if max < initial {
		max = initial
	}
	return func(attempt int) time.Duration {
		if attempt <= 1 {
			return initial
		}
		d := initial
		for i := 1; i < attempt; i++ {
			if d >= max/2 {
				return max
			}
			d *= 2
		}
		if d > max {
			return max
		}
		return d
	}
}
