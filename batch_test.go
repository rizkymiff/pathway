package pathway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestBatch_SizeFlushAndPartialOnClose(t *testing.T) {
	p := New()
	src := FromSlice(p, "nums", []int{1, 2, 3, 4, 5})
	batched := Batch(src, "batch", 2, 0) // size-only, no timer

	got, err := Collect(context.Background(), batched)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("want 3 batches, got %v", got)
	}
	if len(got[0]) != 2 || got[0][0] != 1 || got[0][1] != 2 ||
		len(got[1]) != 2 || got[1][0] != 3 || got[1][1] != 4 ||
		len(got[2]) != 1 || got[2][0] != 5 {
		t.Fatalf("unexpected batches: %v", got)
	}
}

func TestBatch_TimeWindowFlush(t *testing.T) {
	ch := make(chan int, 4)
	ch <- 10
	ch <- 20

	p := New()
	src := FromChan(p, "ch", ch)
	batched := Batch(src, "window", 10, 35*time.Millisecond)

	var mu sync.Mutex
	var batches [][]int
	flushed := make(chan struct{}, 1)

	ToSinkFunc(batched, "sink", func(_ context.Context, b []int) error {
		mu.Lock()
		batches = append(batches, b)
		mu.Unlock()
		select {
		case flushed <- struct{}{}:
		default:
		}
		return nil
	})

	done := make(chan error, 1)
	go func() {
		done <- p.Run(context.Background())
	}()

	select {
	case <-flushed:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for time-window batch flush")
	}

	close(ch)
	if err := <-done; err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 1 || len(batches[0]) != 2 || batches[0][0] != 10 || batches[0][1] != 20 {
		t.Fatalf("want [[10 20]], got %v", batches)
	}
}

func TestBatch_GracefulShutdownFlushesPartial(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan int, 4)
	ch <- 1
	ch <- 2
	ch <- 3

	p := New(WithDrainTimeout(2 * time.Second))
	src := FromChan(p, "ch", ch)
	batched := Batch(src, "batch", 10, 5*time.Second)

	var got [][]int
	ToSinkFunc(batched, "sink", func(_ context.Context, b []int) error {
		got = append(got, b)
		return nil
	})

	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	if err := p.Run(ctx); err != nil {
		t.Fatalf("graceful shutdown must return nil, got %v", err)
	}
	if len(got) != 1 || len(got[0]) != 3 {
		t.Fatalf("expected partial batch of 3 flushed on shutdown, got %v", got)
	}
}

func TestBatch_InvalidMaxSize(t *testing.T) {
	p := New()
	src := FromSlice(p, "nums", []int{1})
	batched := Batch(src, "batch", 0, time.Second)
	_, err := Collect(context.Background(), batched)
	if !errors.Is(err, ErrInvalidPipeline) {
		t.Fatalf("want ErrInvalidPipeline, got %v", err)
	}
}

func TestBatch_RejectsUnsupportedOptions(t *testing.T) {
	cases := []struct {
		name string
		opt  StageOption
	}{
		{"workers > 1", Workers(2)},
		{"retry", Retry(2, ConstantBackoff(time.Millisecond))},
		{"dlq", DLQ(func(context.Context, int, error, Meta) error { return nil })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := New()
			src := FromSlice(p, "nums", []int{1})
			batched := Batch(src, "batch", 2, 0, tc.opt)
			if _, err := Collect(context.Background(), batched); !errors.Is(err, ErrInvalidPipeline) {
				t.Fatalf("%s: want ErrInvalidPipeline, got %v", tc.name, err)
			}
		})
	}
}
