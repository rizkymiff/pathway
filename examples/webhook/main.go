package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/rizkymiff/pathway"
)

type RawWebhook struct {
	ID        string
	Provider  string
	AmountIDR int64
	Signature string
}

type VerifiedTxn struct {
	ID        string
	Provider  string
	AmountIDR int64
}

type consoleObserver struct {
	pathway.NopObserver
}

func (consoleObserver) OnRetry(m pathway.Meta, err error, delay time.Duration) {
	fmt.Printf("[retry] stage=%s attempt=%d delay=%v err=%v\n", m.Stage, m.Attempt, delay, err)
}

func (consoleObserver) OnDLQ(m pathway.Meta, err error) {
	fmt.Printf("[dlq]   stage=%s attempt=%d err=%v\n", m.Stage, m.Attempt, err)
}

func (consoleObserver) OnDrop(stage string, p pathway.OverflowPolicy) {
	fmt.Printf("[drop]  stage=%s policy=%s\n", stage, p)
}

func main() {
	p := pathway.New(
		pathway.WithObserver(consoleObserver{}),
		pathway.WithDrainTimeout(5*time.Second),
	)

	webhooks := []RawWebhook{
		{ID: "TXN-001", Provider: "QRIS", AmountIDR: 50000, Signature: "valid"},
		{ID: "TXN-002", Provider: "VA-BCA", AmountIDR: 150000, Signature: "invalid"},
		{ID: "TXN-003", Provider: "EWALLET", AmountIDR: 75000, Signature: "valid"},
		{ID: "TXN-004", Provider: "QRIS", AmountIDR: 25000, Signature: "valid"},
	}

	raw := pathway.FromSlice(p, "webhook-in", webhooks)

	verified := pathway.Map(raw, "verify-signature", func(_ context.Context, w RawWebhook) (VerifiedTxn, error) {
		if w.Signature != "valid" {
			return VerifiedTxn{}, pathway.Permanent(errors.New("signature mismatch"))
		}
		return VerifiedTxn{ID: w.ID, Provider: w.Provider, AmountIDR: w.AmountIDR}, nil
	},
		pathway.Workers(2),
		pathway.Buffer(16),
		pathway.Retry(2, pathway.ExponentialBackoff(10*time.Millisecond, 100*time.Millisecond)),
		pathway.DLQ(func(_ context.Context, item RawWebhook, err error, _ pathway.Meta) error {
			fmt.Printf("  -> dead-lettered %s (%v)\n", item.ID, err)
			return nil
		}),
	)

	// Batch verified transactions for bulk ledger writes.
	batched := pathway.Batch(verified, "ledger-batch", 2, 100*time.Millisecond)

	// Fan-out: ledger applies backpressure; metrics drops oldest if congested.
	pathway.ToSinkFunc(batched, "ledger-sink", func(_ context.Context, batch []VerifiedTxn) error {
		fmt.Printf("[ledger] committed batch of %d txns: %+v\n", len(batch), batch)
		return nil
	}, pathway.Buffer(8), pathway.Overflow(pathway.Block))

	pathway.ToSinkFunc(verified, "metrics-sink", func(_ context.Context, tx VerifiedTxn) error {
		fmt.Printf("[metric] recorded %s (%s) Rp%d\n", tx.ID, tx.Provider, tx.AmountIDR)
		return nil
	}, pathway.Buffer(16), pathway.Overflow(pathway.DropOldest))

	if err := p.Run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
