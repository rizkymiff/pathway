package pathway

import (
	"fmt"
	"reflect"
	"time"

	"github.com/rizkymiff/pathway/internal/queue"
)

// Batch groups incoming items from in into slices of up to maxSize items,
// flushing whenever maxSize is reached, maxWait elapses since the first item
// in the current batch arrived, or the upstream stream closes.
// When maxWait <= 0, batching is size-only with zero timer allocations.
func Batch[T any](
	in *Stream[T],
	name string,
	maxSize int,
	maxWait time.Duration,
	opts ...StageOption,
) *Stream[[]T] {
	cfg := defaultStageConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var p *Pipeline
	var inQ *queue.Queue[T]
	if in != nil {
		p = in.pipeline
		if cfg.buffer >= 0 {
			inQ = in.addConsumer(name, cfg.buffer, cfg.overflow)
		}
	}

	out := newStream[[]T](p)
	inputType := reflect.TypeOf((*T)(nil)).Elem()

	node := &pipelineNode{
		name:          name,
		kind:          nodeTransform,
		hasDownstream: func() bool { return out.consumerCount() > 0 },
		validate: func() error {
			if maxSize < 1 {
				return fmt.Errorf("%w: batch stage %q maxSize must be >= 1", ErrInvalidPipeline, name)
			}
			if cfg.workers > 1 {
				return fmt.Errorf("%w: batch stage %q does not support Workers > 1", ErrInvalidPipeline, name)
			}
			if cfg.maxRetries > 0 {
				return fmt.Errorf("%w: batch stage %q does not support Retry", ErrInvalidPipeline, name)
			}
			if cfg.dlq != nil {
				return fmt.Errorf("%w: batch stage %q does not support DLQ", ErrInvalidPipeline, name)
			}
			return validateStageConfig(name, cfg, inputType)
		},
		start: func(rc *runContext) {
			rc.wg.Add(1)
			go func() {
				defer rc.wg.Done()
				defer out.closeAll()
				defer rc.recoverPanic(name)

				batch := make([]T, 0, maxSize)
				var timer *time.Timer
				var timerC <-chan time.Time

				stopTimer := func() {
					if timer != nil {
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
						timerC = nil
					}
				}
				defer stopTimer()

				flush := func() bool {
					if len(batch) == 0 {
						return true
					}
					stopTimer()
					var emitted []T
					if len(batch) < maxSize/2 {
						emitted = append([]T(nil), batch...)
						var zero T
						for i := range batch {
							batch[i] = zero
						}
						batch = batch[:0]
					} else {
						emitted = batch
						batch = make([]T, 0, maxSize)
					}
					return out.emit(rc, emitted)
				}

				for {
					item, _, popped, done := inQ.PopOrTimer(rc.abortCh, timerC)
					if done {
						// Flush any partial batch on graceful close (skip if aborted).
						if rc.workCtx.Err() == nil {
							flush()
						}
						return
					}
					if !popped {
						// Timer fired: skip flush if pipeline already aborted.
						timerC = nil
						if rc.workCtx.Err() != nil {
							return
						}
						if !flush() {
							return
						}
						continue
					}

					batch = append(batch, item)
					if len(batch) >= maxSize {
						if !flush() {
							return
						}
						continue
					}
					if len(batch) == 1 && maxWait > 0 {
						if timer == nil {
							timer = time.NewTimer(maxWait)
						} else {
							timer.Reset(maxWait)
						}
						timerC = timer.C
					}
				}
			}()
		},
	}

	if p != nil {
		p.registerNode(node)
	}
	return out
}
