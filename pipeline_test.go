package pathway

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type funcSource[T any] struct {
	next  func(ctx context.Context) (T, error)
	close func(ctx context.Context) error
}

func (s *funcSource[T]) Next(ctx context.Context) (T, error) { return s.next(ctx) }
func (s *funcSource[T]) Close(ctx context.Context) error {
	if s.close != nil {
		return s.close(ctx)
	}
	return nil
}

type closableSink[T any] struct {
	write func(ctx context.Context, item T) error
	close func(ctx context.Context) error
}

func (s *closableSink[T]) Write(ctx context.Context, item T) error { return s.write(ctx, item) }
func (s *closableSink[T]) Close(ctx context.Context) error {
	if s.close != nil {
		return s.close(ctx)
	}
	return nil
}

func TestPipeline_FromSliceCollect(t *testing.T) {
	p := New()
	s := FromSlice(p, "nums", []int{1, 2, 3, 4, 5})
	got, err := Collect(context.Background(), s)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 5 || got[0] != 1 || got[4] != 5 {
		t.Fatalf("want [1 2 3 4 5], got %v", got)
	}
}

func TestPipeline_ValidationErrors(t *testing.T) {
	t.Run("empty pipeline", func(t *testing.T) {
		p := New()
		if err := p.Run(context.Background()); !errors.Is(err, ErrInvalidPipeline) {
			t.Fatalf("want ErrInvalidPipeline, got %v", err)
		}
	})

	t.Run("duplicate stage name", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "dup", []int{1})
		ToSinkFunc(s, "dup", func(context.Context, int) error { return nil })
		if err := p.Run(context.Background()); !errors.Is(err, ErrInvalidPipeline) {
			t.Fatalf("want ErrInvalidPipeline, got %v", err)
		}
	})

	t.Run("dangling stream without sink", func(t *testing.T) {
		p := New()
		_ = FromSlice(p, "orphan", []int{1, 2})
		if err := p.Run(context.Background()); !errors.Is(err, ErrInvalidPipeline) {
			t.Fatalf("want ErrInvalidPipeline, got %v", err)
		}
	})

	t.Run("zero buffer with drop policy", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "src", []int{1})
		ToSinkFunc(s, "sink", func(context.Context, int) error { return nil }, Buffer(0), Overflow(DropOldest))
		if err := p.Run(context.Background()); !errors.Is(err, ErrInvalidPipeline) {
			t.Fatalf("want ErrInvalidPipeline, got %v", err)
		}
	})

	t.Run("mismatched DLQ type", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "src", []int{1})
		ToSinkFunc(s, "sink", func(context.Context, int) error { return nil },
			DLQ(func(context.Context, string, error, Meta) error { return nil }),
		)
		if err := p.Run(context.Background()); !errors.Is(err, ErrInvalidPipeline) {
			t.Fatalf("want ErrInvalidPipeline, got %v", err)
		}
	})

	t.Run("run twice returns ErrAlreadyRun", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "src", []int{1})
		ToSinkFunc(s, "sink", func(context.Context, int) error { return nil })
		if err := p.Run(context.Background()); err != nil {
			t.Fatalf("first run: %v", err)
		}
		if err := p.Run(context.Background()); !errors.Is(err, ErrAlreadyRun) {
			t.Fatalf("second run: want ErrAlreadyRun, got %v", err)
		}
	})
}

func TestPipeline_GracefulShutdownReturnsNilAndClosesInOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	var closeOrder []string
	var written []int
	var emitted int32

	src := &funcSource[int]{
		next: func(sctx context.Context) (int, error) {
			n := int(atomic.AddInt32(&emitted, 1))
			if n <= 3 {
				return n, nil
			}
			// Trigger graceful shutdown after 3 items are emitted.
			cancel()
			<-sctx.Done()
			return 0, io.EOF
		},
		close: func(cctx context.Context) error {
			if cctx.Err() != nil {
				return errors.New("expected live closeCtx for source")
			}
			mu.Lock()
			closeOrder = append(closeOrder, "source")
			mu.Unlock()
			return nil
		},
	}

	sink := &closableSink[int]{
		write: func(wctx context.Context, v int) error {
			time.Sleep(15 * time.Millisecond)
			mu.Lock()
			written = append(written, v)
			mu.Unlock()
			return nil
		},
		close: func(cctx context.Context) error {
			if cctx.Err() != nil {
				return errors.New("expected live closeCtx for sink")
			}
			mu.Lock()
			closeOrder = append(closeOrder, "sink")
			mu.Unlock()
			return nil
		},
	}

	p := New(WithDrainTimeout(2 * time.Second))
	s := FromSource[int](p, "src", src)
	ToSink[int](s, "sink", sink, Buffer(8))

	if err := p.Run(ctx); err != nil {
		t.Fatalf("graceful shutdown must return nil, got %v", err)
	}
	if len(written) != 3 {
		t.Fatalf("expected all 3 in-flight items drained, got %v", written)
	}
	if len(closeOrder) != 2 || closeOrder[0] != "sink" || closeOrder[1] != "source" {
		t.Fatalf("expected reverse close order [sink source], got %v", closeOrder)
	}
}

func TestPipeline_DrainTimeoutReturnsErrDrainTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	src := &funcSource[int]{
		next: func(sctx context.Context) (int, error) {
			select {
			case <-sctx.Done():
				return 0, io.EOF
			default:
				return 1, nil
			}
		},
	}

	var once sync.Once
	sink := SinkFunc[int](func(wctx context.Context, _ int) error {
		once.Do(func() { close(started) })
		<-wctx.Done()
		return wctx.Err()
	})

	p := New(WithDrainTimeout(40 * time.Millisecond))
	s := FromSource[int](p, "src", src)
	ToSink[int](s, "slow-sink", sink, Buffer(1))

	go func() {
		<-started
		cancel()
	}()

	err := p.Run(ctx)
	if !errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("want ErrDrainTimeout, got %v", err)
	}
}

func TestPipeline_SourceRetryAndFatal(t *testing.T) {
	t.Run("retries transient error then succeeds", func(t *testing.T) {
		var attempts int
		src := &funcSource[int]{
			next: func(context.Context) (int, error) {
				attempts++
				if attempts <= 2 {
					return 0, Retryable(errors.New("temp rpc glitch"))
				}
				if attempts == 3 {
					return 99, nil
				}
				return 0, io.EOF
			},
		}
		p := New()
		s := FromSource[int](p, "rpc", src, SourceRetry(3, ConstantBackoff(time.Millisecond)))
		got, err := Collect(context.Background(), s)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(got) != 1 || got[0] != 99 {
			t.Fatalf("want [99], got %v", got)
		}
	})

	t.Run("permanent error from source is fatal", func(t *testing.T) {
		sentinel := errors.New("corrupt frame")
		attempts := 0
		src := &funcSource[int]{
			next: func(context.Context) (int, error) {
				attempts++
				return 0, Permanent(Retryable(sentinel))
			},
		}
		p := New()
		s := FromSource[int](p, "rpc", src, SourceRetry(3, ConstantBackoff(time.Millisecond)))
		_, err := Collect(context.Background(), s)
		if !errors.Is(err, sentinel) {
			t.Fatalf("want sentinel error, got %v", err)
		}
		if attempts != 1 {
			t.Fatalf("expected 1 attempt without retry, got %d", attempts)
		}
	})
}

func TestPipeline_PreCanceledContextIngestsNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var ingested int32
	src := &funcSource[int]{
		next: func(sctx context.Context) (int, error) {
			if sctx.Err() != nil {
				return 0, io.EOF
			}
			atomic.AddInt32(&ingested, 1)
			return 1, nil
		},
	}

	p := New()
	s := FromSource[int](p, "src", src)
	got, err := Collect(ctx, s)
	if err != nil {
		t.Fatalf("want nil on pre-cancelled context, got %v", err)
	}
	if len(got) != 0 || atomic.LoadInt32(&ingested) != 0 {
		t.Fatalf("expected 0 items ingested, got len=%d ingested=%d", len(got), ingested)
	}
}

func TestPipeline_AuditRegressions(t *testing.T) {
	t.Run("negative buffer reports buffer error directly", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "src", []int{1})
		ToSinkFunc(s, "sink", func(context.Context, int) error { return nil }, Buffer(-1))
		err := p.Run(context.Background())
		if !errors.Is(err, ErrInvalidPipeline) || err.Error() == "" {
			t.Fatalf("want ErrInvalidPipeline, got %v", err)
		}
		if err.Error() != `pathway: invalid pipeline: stage "sink" buffer must be >= 0` {
			t.Fatalf("unexpected error message: %v", err)
		}
	})

	t.Run("invalid overflow policy rejected", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "src", []int{1})
		ToSinkFunc(s, "sink", func(context.Context, int) error { return nil }, Overflow(OverflowPolicy(99)))
		if err := p.Run(context.Background()); !errors.Is(err, ErrInvalidPipeline) {
			t.Fatalf("want ErrInvalidPipeline, got %v", err)
		}
	})

	t.Run("Collect does not collide with user stage named _collect and rejects already-run", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "_collect", []int{7, 8})
		got, err := Collect(context.Background(), s)
		if err != nil || len(got) != 2 {
			t.Fatalf("want [7 8], nil; got %v, %v", got, err)
		}
		if _, err := Collect(context.Background(), s); !errors.Is(err, ErrAlreadyRun) {
			t.Fatalf("second Collect: want ErrAlreadyRun, got %v", err)
		}
	})

	t.Run("Collect skips generated names already used by user", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "_collect#1", []int{7, 8})
		got, err := Collect(context.Background(), s)
		if err != nil || len(got) != 2 {
			t.Fatalf("want [7 8], nil; got %v, %v", got, err)
		}
	})

	t.Run("concurrent Collect registers unique names and runs once", func(t *testing.T) {
		p := New()
		s := FromSlice(p, "src", []int{1, 2, 3})

		start := make(chan struct{})
		type result struct {
			got []int
			err error
		}
		results := make(chan result, 2)
		for i := 0; i < 2; i++ {
			go func() {
				<-start
				got, err := Collect(context.Background(), s)
				results <- result{got, err}
			}()
		}
		close(start)

		var okCount, alreadyRunCount int
		for i := 0; i < 2; i++ {
			r := <-results
			switch {
			case r.err == nil:
				okCount++
				if len(r.got) != 3 {
					t.Fatalf("want 3 items, got %v", r.got)
				}
			case errors.Is(r.err, ErrAlreadyRun):
				alreadyRunCount++
			default:
				t.Fatalf("unexpected error: %v", r.err)
			}
		}
		if okCount != 1 || alreadyRunCount != 1 {
			t.Fatalf("want 1 success and 1 ErrAlreadyRun, got ok=%d alreadyRun=%d", okCount, alreadyRunCount)
		}
	})

	t.Run("custom sink error after DrainTimeout still returns ErrDrainTimeout", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		started := make(chan struct{})
		var once sync.Once
		src := &funcSource[int]{
			next: func(sctx context.Context) (int, error) {
				select {
				case <-sctx.Done():
					return 0, io.EOF
				default:
					return 1, nil
				}
			},
		}
		p := New(WithDrainTimeout(30 * time.Millisecond))
		s := FromSource[int](p, "src", src)
		ToSinkFunc(s, "sink", func(wctx context.Context, _ int) error {
			once.Do(func() { close(started) })
			<-wctx.Done()
			return errors.New("custom driver bad conn") // does NOT wrap context.Canceled
		}, Buffer(1))

		go func() {
			<-started
			cancel()
		}()

		if err := p.Run(ctx); !errors.Is(err, ErrDrainTimeout) {
			t.Fatalf("want ErrDrainTimeout, got %v", err)
		}
	})

	t.Run("SourceRetry exhaustion is fatal", func(t *testing.T) {
		sentinel := errors.New("rpc down")
		src := &funcSource[int]{
			next: func(context.Context) (int, error) {
				return 0, Retryable(sentinel)
			},
		}
		p := New()
		s := FromSource[int](p, "rpc", src, SourceRetry(2, ConstantBackoff(time.Millisecond)))
		if _, err := Collect(context.Background(), s); !errors.Is(err, sentinel) {
			t.Fatalf("want sentinel error, got %v", err)
		}
	})

	t.Run("Closer.Close error returned on clean run", func(t *testing.T) {
		closeSentinel := errors.New("flush failed")
		sink := &closableSink[int]{
			write: func(context.Context, int) error { return nil },
			close: func(context.Context) error { return closeSentinel },
		}
		p := New()
		s := FromSlice(p, "src", []int{1})
		ToSink[int](s, "sink", sink)
		if err := p.Run(context.Background()); !errors.Is(err, closeSentinel) {
			t.Fatalf("want closeSentinel, got %v", err)
		}
	})
}
