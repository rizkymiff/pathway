package pathway

import (
	"context"
	"reflect"
	"time"
)

const (
	defaultDrainTimeout = 10 * time.Second
	defaultBufferSize   = 16
	defaultWorkers      = 1
)

type pipelineConfig struct {
	observer     Observer
	drainTimeout time.Duration
}

func defaultPipelineConfig() pipelineConfig {
	return pipelineConfig{
		observer:     NopObserver{},
		drainTimeout: defaultDrainTimeout,
	}
}

// PipelineOption configures a Pipeline created via New.
type PipelineOption func(*pipelineConfig)

// WithObserver attaches an Observer to receive stage lifecycle and metric callbacks.
func WithObserver(obs Observer) PipelineOption {
	return func(c *pipelineConfig) {
		if obs != nil {
			c.observer = obs
		}
	}
}

// WithDrainTimeout sets the maximum duration allowed for in-flight items and
// open batches to drain on graceful cancellation (ctx.Done) before returning ErrDrainTimeout.
func WithDrainTimeout(d time.Duration) PipelineOption {
	return func(c *pipelineConfig) {
		c.drainTimeout = d
	}
}

type sourceConfig struct {
	maxRetries int
	backoff    BackoffFunc
}

// SourceOption configures a Source stage created via FromSource.
type SourceOption func(*sourceConfig)

// SourceRetry retries Retryable errors returned by Source.Next up to maxRetries times.
func SourceRetry(maxRetries int, backoff BackoffFunc) SourceOption {
	return func(c *sourceConfig) {
		c.maxRetries = maxRetries
		c.backoff = backoff
	}
}

type dlqBinding struct {
	itemType reflect.Type
	invoke   func(ctx context.Context, item any, err error, meta Meta) error
}

type stageConfig struct {
	workers    int
	buffer     int
	overflow   OverflowPolicy
	maxRetries int
	backoff    BackoffFunc
	dlq        *dlqBinding
}

func defaultStageConfig() stageConfig {
	return stageConfig{
		workers:  defaultWorkers,
		buffer:   defaultBufferSize,
		overflow: Block,
	}
}

// StageOption configures Map, Filter, Batch, and ToSink stages.
type StageOption func(*stageConfig)

// Workers sets the fixed worker goroutine count for a stage (default 1).
func Workers(n int) StageOption {
	return func(c *stageConfig) {
		c.workers = n
	}
}

// Buffer sets the bounded input queue capacity for a stage (default 16).
// Buffer(0) creates an unbuffered handoff queue and is only valid with Overflow(Block).
func Buffer(n int) StageOption {
	return func(c *stageConfig) {
		c.buffer = n
	}
}

// Overflow sets the backpressure policy when a stage's input queue is full (default Block).
func Overflow(policy OverflowPolicy) StageOption {
	return func(c *stageConfig) {
		c.overflow = policy
	}
}

// Retry retries Retryable errors up to maxRetries times (1 + maxRetries total attempts)
// using backoff between attempts.
func Retry(maxRetries int, backoff BackoffFunc) StageOption {
	return func(c *stageConfig) {
		c.maxRetries = maxRetries
		c.backoff = backoff
	}
}

// DLQ registers a dead-letter handler for Permanent errors and exhausted Retryable errors.
// Type T must match the stage's input item type (validated pre-flight in Pipeline.Run).
func DLQ[T any](fn func(ctx context.Context, item T, err error, meta Meta) error) StageOption {
	return func(c *stageConfig) {
		if fn == nil {
			return
		}
		c.dlq = &dlqBinding{
			itemType: reflect.TypeOf((*T)(nil)).Elem(),
			invoke: func(ctx context.Context, item any, err error, meta Meta) error {
				typed, _ := item.(T)
				return fn(ctx, typed, err, meta)
			},
		}
	}
}
