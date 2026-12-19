package pathway

import (
	"context"
	"fmt"
	"reflect"
	"sync/atomic"

	"github.com/rizkymiff/pathway/internal/queue"
)

// Map attaches a typed transform stage A -> B to in and returns the resulting Stream[B].
func Map[A, B any](
	in *Stream[A],
	name string,
	fn func(context.Context, A) (B, error),
	opts ...StageOption,
) *Stream[B] {
	cfg := defaultStageConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var p *Pipeline
	var inQ *queue.Queue[A]
	if in != nil {
		p = in.pipeline
		if cfg.buffer >= 0 {
			inQ = in.addConsumer(name, cfg.buffer, cfg.overflow)
		}
	}

	out := newStream[B](p)
	inputType := reflect.TypeOf((*A)(nil)).Elem()

	node := &pipelineNode{
		name:          name,
		kind:          nodeTransform,
		hasDownstream: func() bool { return out.consumerCount() > 0 },
		validate: func() error {
			if in == nil {
				return fmt.Errorf("%w: stage %q input stream must not be nil", ErrInvalidPipeline, name)
			}
			if fn == nil {
				return fmt.Errorf("%w: stage %q transform func must not be nil", ErrInvalidPipeline, name)
			}
			return validateStageConfig(name, cfg, inputType)
		},
		start: func(rc *runContext) {
			remaining := int32(cfg.workers)
			for w := 0; w < cfg.workers; w++ {
				rc.wg.Add(1)
				go func() {
					defer rc.wg.Done()
					defer func() {
						if atomic.AddInt32(&remaining, -1) == 0 {
							out.closeAll()
						}
					}()
					defer rc.recoverPanic(name)

					for {
						item, depth, ok := inQ.Pop(rc.abortCh)
						if !ok {
							return
						}
						res, emitted, err := execStageItem(rc, name, cfg, item, depth, fn)
						if err != nil {
							rc.fail(err)
							return
						}
						if emitted {
							if !out.emit(rc, res) {
								return
							}
						}
					}
				}()
			}
		},
	}

	if p != nil {
		p.registerNode(node)
	}
	return out
}

// Filter attaches a typed predicate stage to in, forwarding only items for which fn returns true.
func Filter[T any](
	in *Stream[T],
	name string,
	fn func(context.Context, T) (bool, error),
	opts ...StageOption,
) *Stream[T] {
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

	out := newStream[T](p)
	inputType := reflect.TypeOf((*T)(nil)).Elem()

	node := &pipelineNode{
		name:          name,
		kind:          nodeTransform,
		hasDownstream: func() bool { return out.consumerCount() > 0 },
		validate: func() error {
			if in == nil {
				return fmt.Errorf("%w: stage %q input stream must not be nil", ErrInvalidPipeline, name)
			}
			if fn == nil {
				return fmt.Errorf("%w: stage %q filter func must not be nil", ErrInvalidPipeline, name)
			}
			return validateStageConfig(name, cfg, inputType)
		},
		start: func(rc *runContext) {
			remaining := int32(cfg.workers)
			for w := 0; w < cfg.workers; w++ {
				rc.wg.Add(1)
				go func() {
					defer rc.wg.Done()
					defer func() {
						if atomic.AddInt32(&remaining, -1) == 0 {
							out.closeAll()
						}
					}()
					defer rc.recoverPanic(name)

					for {
						item, depth, ok := inQ.Pop(rc.abortCh)
						if !ok {
							return
						}
						keep, emitted, err := execStageItem(rc, name, cfg, item, depth, fn)
						if err != nil {
							rc.fail(err)
							return
						}
						if emitted && keep {
							if !out.emit(rc, item) {
								return
							}
						}
					}
				}()
			}
		},
	}

	if p != nil {
		p.registerNode(node)
	}
	return out
}
