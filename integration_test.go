package pathway

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type webhookPayload struct {
	ID       string
	Amount   int64
	Poison   bool
	Flaky    bool
}

type verifiedEvent struct {
	ID     string
	Amount int64
}

func TestIntegration_PaymentWebhookPipeline(t *testing.T) {
	obs := &recordingObserver{}
	p := New(WithObserver(obs), WithDrainTimeout(2*time.Second))

	payloads := []webhookPayload{
		{ID: "tx-1", Amount: 10000},
		{ID: "tx-2", Amount: 25000, Flaky: true},
		{ID: "tx-bad", Amount: -1, Poison: true},
		{ID: "tx-3", Amount: 50000},
		{ID: "tx-4", Amount: 75000},
	}

	var mu sync.Mutex
	flakyHits := 0
	var dlqIDs []string
	var ledgerBatches [][]verifiedEvent
	var metricsCount int32

	raw := FromSlice(p, "webhooks", payloads)
	verified := Map(raw, "verify", func(_ context.Context, in webhookPayload) (verifiedEvent, error) {
		if in.Poison {
			return verifiedEvent{}, Permanent(errors.New("invalid signature"))
		}
		if in.Flaky {
			mu.Lock()
			flakyHits++
			hit := flakyHits
			mu.Unlock()
			if hit == 1 {
				return verifiedEvent{}, Retryable(errors.New("db lock timeout"))
			}
		}
		return verifiedEvent{ID: in.ID, Amount: in.Amount}, nil
	},
		Workers(2),
		Buffer(8),
		Retry(2, ConstantBackoff(time.Millisecond)),
		DLQ(func(_ context.Context, item webhookPayload, _ error, _ Meta) error {
			mu.Lock()
			dlqIDs = append(dlqIDs, item.ID)
			mu.Unlock()
			return nil
		}),
	)

	batched := Batch(verified, "ledger-batch", 2, 100*time.Millisecond)
	ToSinkFunc(batched, "ledger", func(_ context.Context, b []verifiedEvent) error {
		mu.Lock()
		ledgerBatches = append(ledgerBatches, b)
		mu.Unlock()
		return nil
	}, Buffer(4), Overflow(Block))

	ToSinkFunc(verified, "metrics", func(_ context.Context, _ verifiedEvent) error {
		atomic.AddInt32(&metricsCount, 1)
		return nil
	}, Buffer(16), Overflow(DropOldest))

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("pipeline failed: %v", err)
	}

	totalLedger := 0
	for _, b := range ledgerBatches {
		totalLedger += len(b)
	}
	if totalLedger != 4 {
		t.Fatalf("expected 4 verified events in ledger batches, got %d (%v)", totalLedger, ledgerBatches)
	}
	if len(dlqIDs) != 1 || dlqIDs[0] != "tx-bad" {
		t.Fatalf("expected [tx-bad] in DLQ, got %v", dlqIDs)
	}
	if atomic.LoadInt32(&metricsCount) == 0 {
		t.Fatal("expected metrics sink to receive events")
	}
}

func TestIntegration_NoGoroutineLeaks(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	// 1. Normal completion
	p1 := New()
	s1 := FromSlice(p1, "src", []int{1, 2, 3, 4})
	m1 := Map(s1, "map", func(_ context.Context, n int) (int, error) { return n * 2, nil }, Workers(4))
	b1 := Batch(m1, "batch", 2, 20*time.Millisecond)
	if _, err := Collect(context.Background(), b1); err != nil {
		t.Fatalf("p1: %v", err)
	}

	// 2. Fatal error
	p2 := New()
	s2 := FromSlice(p2, "src", []int{1, 2, 3})
	m2 := Map(s2, "fail", func(_ context.Context, _ int) (int, error) { return 0, errors.New("fatal") }, Workers(2))
	if _, err := Collect(context.Background(), m2); err == nil {
		t.Fatal("p2: expected error")
	}

	// 3. Panic recovery
	p3 := New()
	s3 := FromSlice(p3, "src", []int{1, 2, 3})
	m3 := Map(s3, "panic", func(_ context.Context, _ int) (int, error) { panic("oops") }, Workers(2))
	if _, err := Collect(context.Background(), m3); err == nil {
		t.Fatal("p3: expected panic error")
	}

	// 4. Graceful cancel
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan int, 2)
	ch <- 1
	p4 := New(WithDrainTimeout(time.Second))
	s4 := FromChan(p4, "ch", ch)
	b4 := Batch(s4, "batch", 10, time.Second)
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	if _, err := Collect(ctx, b4); err != nil {
		t.Fatalf("p4: %v", err)
	}

	// Allow runtime scheduler to reap exited goroutines.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseline+1 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("goroutine leak detected: baseline=%d, current=%d", baseline, runtime.NumGoroutine())
}

func BenchmarkPipeline_Throughput(b *testing.B) {
	items := make([]int, 1000)
	for i := range items {
		items[i] = i
	}
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		p := New()
		s := FromSlice(p, "src", items)
		m := Map(s, "double", func(_ context.Context, n int) (int, error) { return n * 2, nil }, Workers(2), Buffer(64))
		batched := Batch(m, "batch", 64, 0, Buffer(64))
		ToSinkFunc(batched, "sink", func(context.Context, []int) error { return nil }, Buffer(16))
		if err := p.Run(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
