package pathway

import "time"

// OverflowPolicy defines how a bounded edge queue behaves when full.
type OverflowPolicy int

const (
	// Block applies backpressure to the upstream producer until space is available.
	Block OverflowPolicy = iota
	// DropOldest evicts the oldest queued item to admit the newest item without blocking.
	DropOldest
	// DropNewest discards the incoming item without blocking.
	DropNewest
)

// String returns the human-readable policy name.
func (p OverflowPolicy) String() string {
	switch p {
	case Block:
		return "block"
	case DropOldest:
		return "drop_oldest"
	case DropNewest:
		return "drop_newest"
	default:
		return "unknown"
	}
}

// Meta carries per-attempt execution context passed to DLQ handlers and Observers.
type Meta struct {
	Stage      string
	Attempt    int
	Duration   time.Duration
	QueueDepth int
}

// Observer receives lifecycle and performance callbacks from pipeline stages.
// Embed NopObserver to implement only the callbacks you need.
type Observer interface {
	OnEnqueue(stage string, queueDepth int)
	OnProcess(meta Meta, err error)
	OnRetry(meta Meta, err error, delay time.Duration)
	OnDLQ(meta Meta, err error)
	OnDrop(stage string, policy OverflowPolicy)
}

// NopObserver is a no-op Observer implementation safe to embed.
type NopObserver struct{}

func (NopObserver) OnEnqueue(string, int)                    {}
func (NopObserver) OnProcess(Meta, error)                    {}
func (NopObserver) OnRetry(Meta, error, time.Duration)       {}
func (NopObserver) OnDLQ(Meta, error)                        {}
func (NopObserver) OnDrop(string, OverflowPolicy)            {}
