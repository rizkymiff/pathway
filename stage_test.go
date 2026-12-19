package pathway

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type recordingObserver struct {
	NopObserver
	mu      sync.Mutex
	drops   int
	retries int
	dlqs    int
}

func (o *recordingObserver) OnDrop(string, OverflowPolicy) {
	o.mu.Lock()
	o.drops++
	o.mu.Unlock()
}

func (o *recordingObserver) OnRetry(Meta, error, time.Duration) {
	o.mu.Lock()
	o.retries++
	o.mu.Unlock()
}

func (o *recordingObserver) OnDLQ(Meta, error) {
	o.mu.Lock()
	o.dlqs++
	o.mu.Unlock()
}

func TestStage_MapAndFilterWorkers(t *testing.T) {
	p := New()
	src := FromSlice(p, "nums", []int{1, 2, 3, 4, 5, 6})
	evens := Filter(src, "evens", func(_ context.Context, n int) (bool, error) {
		return n%2 == 0, nil
	}, Workers(2))
	doubled := Map(evens, "double", func(_ context.Context, n int) (int, error) {
		return n * 10, nil
	}, Workers(4))

	got, err := Collect(context.Background(), doubled)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	sort.Ints(got)
	want := []int{20, 40, 60}
	if len(got) != len(want) {
		t.Fatalf("want %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("want %v, got %v", want, got)
		}
	}
}

func TestStage_RetryableThenSuccessAndExhaustedToDLQ(t *testing.T) {
	obs := &recordingObserver{}
	p := New(WithObserver(obs))

	var mu sync.Mutex
	attemptsByItem := make(map[int]int)
	var dlqItems []int
	var dlqAttempts []int

	src := FromSlice(p, "items", []int{1, 2})
	mapped := Map(src, "process", func(_ context.Context, n int) (int, error) {
		mu.Lock()
		attemptsByItem[n]++
		att := attemptsByItem[n]
		mu.Unlock()

		if n == 1 && att <= 2 {
			return 0, Retryable(errors.New("transient"))
		}
		if n == 2 {
			return 0, Retryable(errors.New("always transient"))
		}
		return n * 100, nil
	},
		Retry(3, ConstantBackoff(time.Millisecond)),
		DLQ(func(_ context.Context, item int, _ error, meta Meta) error {
			mu.Lock()
			dlqItems = append(dlqItems, item)
			dlqAttempts = append(dlqAttempts, meta.Attempt)
			mu.Unlock()
			return nil
		}),
	)

	got, err := Collect(context.Background(), mapped)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 1 || got[0] != 100 {
		t.Fatalf("want [100], got %v", got)
	}
	if len(dlqItems) != 1 || dlqItems[0] != 2 || dlqAttempts[0] != 4 {
		t.Fatalf("want DLQ item 2 at attempt 4, got items=%v attempts=%v", dlqItems, dlqAttempts)
	}
	if obs.dlqs != 1 || obs.retries != 5 {
		t.Fatalf("observer want dlqs=1 retries=5, got dlqs=%d retries=%d", obs.dlqs, obs.retries)
	}
}

func TestStage_PermanentRoutesImmediatelyToDLQ(t *testing.T) {
	p := New()
	var dlqItem string
	var dlqAttempt int

	src := FromSlice(p, "raw", []string{"bad", "good"})
	parsed := Map(src, "parse", func(_ context.Context, s string) (string, error) {
		if s == "bad" {
			return "", Permanent(errors.New("invalid signature"))
		}
		return strings.ToUpper(s), nil
	},
		Retry(3, ConstantBackoff(time.Millisecond)),
		DLQ(func(_ context.Context, item string, _ error, meta Meta) error {
			dlqItem = item
			dlqAttempt = meta.Attempt
			return nil
		}),
	)

	got, err := Collect(context.Background(), parsed)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 1 || got[0] != "GOOD" {
		t.Fatalf("want [GOOD], got %v", got)
	}
	if dlqItem != "bad" || dlqAttempt != 1 {
		t.Fatalf("want DLQ 'bad' at attempt 1, got %q attempt=%d", dlqItem, dlqAttempt)
	}
}

func TestStage_UnclassifiedErrorIsFatal(t *testing.T) {
	p := New()
	dlqCalled := false
	sentinel := errors.New("unexpected nil pointer")

	src := FromSlice(p, "raw", []int{1, 2, 3})
	mapped := Map(src, "work", func(_ context.Context, _ int) (int, error) {
		return 0, sentinel
	}, DLQ(func(context.Context, int, error, Meta) error {
		dlqCalled = true
		return nil
	}))

	_, err := Collect(context.Background(), mapped)
	if !errors.Is(err, sentinel) {
		t.Fatalf("want sentinel fatal error, got %v", err)
	}
	if dlqCalled {
		t.Fatal("unclassified error must not be routed to DLQ")
	}
}

func TestStage_FanOutIsolation(t *testing.T) {
	obs := &recordingObserver{}
	p := New(WithObserver(obs))

	const total = 30
	items := make([]int, total)
	for i := range items {
		items[i] = i + 1
	}

	src := FromSlice(p, "events", items)
	passed := Map(src, "tag", func(_ context.Context, n int) (int, error) {
		return n, nil
	})

	var auditCount int32
	ToSinkFunc(passed, "audit", func(_ context.Context, _ int) error {
		atomic.AddInt32(&auditCount, 1)
		return nil
	}, Buffer(8), Overflow(Block))

	var metricsCount int32
	ToSinkFunc(passed, "metrics", func(_ context.Context, _ int) error {
		time.Sleep(15 * time.Millisecond)
		atomic.AddInt32(&metricsCount, 1)
		return nil
	}, Buffer(2), Overflow(DropOldest))

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := atomic.LoadInt32(&auditCount); got != total {
		t.Fatalf("audit sink must receive all %d items, got %d", total, got)
	}
	obs.mu.Lock()
	drops := obs.drops
	obs.mu.Unlock()
	if drops == 0 {
		t.Fatalf("expected slow DropOldest metrics sink to record drops, got 0")
	}
}

func TestStage_PanicRecovery(t *testing.T) {
	p := New()
	src := FromSlice(p, "raw", []int{1, 2, 3})
	mapped := Map(src, "explode", func(_ context.Context, _ int) (int, error) {
		panic("boom")
	})

	_, err := Collect(context.Background(), mapped)
	if err == nil || !strings.Contains(err.Error(), "explode") {
		t.Fatalf("expected recovered panic error mentioning stage 'explode', got %v", err)
	}
}

func TestStage_AbortDoesNotTriggerRetryOrDLQ(t *testing.T) {
	obs := &recordingObserver{}
	p := New(WithObserver(obs), WithDrainTimeout(30*time.Millisecond))

	dlqCalled := int32(0)
	started := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	src := FromSlice(p, "raw", []int{1})
	mapped := Map(src, "slow", func(wctx context.Context, _ int) (int, error) {
		close(started)
		<-wctx.Done()
		return 0, Permanent(wctx.Err())
	},
		Retry(3, ConstantBackoff(time.Millisecond)),
		DLQ(func(context.Context, int, error, Meta) error {
			atomic.AddInt32(&dlqCalled, 1)
			return nil
		}),
	)

	ToSinkFunc(mapped, "sink", func(context.Context, int) error { return nil })

	go func() {
		<-started
		cancel()
	}()

	err := p.Run(ctx)
	if !errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("want ErrDrainTimeout, got %v", err)
	}
	if atomic.LoadInt32(&dlqCalled) != 0 {
		t.Fatalf("DLQ must not be called on shutdown cancellation, called %d times", dlqCalled)
	}
	obs.mu.Lock()
	dlqs, retries := obs.dlqs, obs.retries
	obs.mu.Unlock()
	if dlqs != 0 || retries != 0 {
		t.Fatalf("expected 0 DLQ and 0 retry events on abort, got dlqs=%d retries=%d", dlqs, retries)
	}
}

func TestStage_PermanentPrecedenceAndDLQFailure(t *testing.T) {
	t.Run("Permanent wrapping Retryable skips retries", func(t *testing.T) {
		p := New()
		var attempts int
		src := FromSlice(p, "raw", []int{1})
		mapped := Map(src, "work", func(context.Context, int) (int, error) {
			attempts++
			return 0, Permanent(Retryable(errors.New("override to poison")))
		},
			Retry(3, ConstantBackoff(time.Millisecond)),
			DLQ(func(context.Context, int, error, Meta) error { return nil }),
		)
		if _, err := Collect(context.Background(), mapped); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if attempts != 1 {
			t.Fatalf("want 1 attempt (no retry), got %d", attempts)
		}
	})

	t.Run("DLQ handler error is fatal", func(t *testing.T) {
		dlqErr := errors.New("dlq broker unreachable")
		p := New()
		src := FromSlice(p, "raw", []int{1})
		mapped := Map(src, "work", func(context.Context, int) (int, error) {
			return 0, Permanent(errors.New("bad item"))
		},
			DLQ(func(context.Context, int, error, Meta) error { return dlqErr }),
		)
		if _, err := Collect(context.Background(), mapped); !errors.Is(err, dlqErr) {
			t.Fatalf("want dlqErr, got %v", err)
		}
	})
}
