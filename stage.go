package pathway

import (
	"context"
	"fmt"
	"reflect"
	"sync/atomic"

	"github.com/rizkymiff/pathway/internal/queue"
)

type transformResult[B any] struct {
	val  B
	emit bool
}

func addTransform[A, B any](
	in *Stream[A],
	name string,
	fnNil bool,
	fnLabel string,
	step func(context.Context, A) (transformResult[B], error),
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
			if fnNil {
				return fmt.Errorf("%w: stage %q %s must not be nil", ErrInvalidPipeline, name, fnLabel)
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
						res, okEmit, err := execStageItem(rc, name, cfg, item, depth, step)
						if err != nil {
							rc.fail(err)
							return
						}
						if okEmit && res.emit {
							if !out.emit(rc, res.val) {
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

// Map attaches a typed transform stage A -> B to in and returns the resulting Stream[B].
func Map[A, B any](
	in *Stream[A],
	name string,
	fn func(context.Context, A) (B, error),
	opts ...StageOption,
) *Stream[B] {
	return addTransform[A, B](in, name, fn == nil, "transform func", func(ctx context.Context, a A) (transformResult[B], error) {
		b, err := fn(ctx, a)
		return transformResult[B]{val: b, emit: err == nil}, err
	}, opts...)
}

// Filter attaches a typed predicate stage to in, forwarding only items for which fn returns true.
func Filter[T any](
	in *Stream[T],
	name string,
	fn func(context.Context, T) (bool, error),
	opts ...StageOption,
) *Stream[T] {
	return addTransform[T, T](in, name, fn == nil, "filter func", func(ctx context.Context, item T) (transformResult[T], error) {
		keep, err := fn(ctx, item)
		return transformResult[T]{val: item, emit: keep && err == nil}, err
	}, opts...)
}
