package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rizkymiff/pathway"
)

type RawPacket struct {
	Seq      int
	Severity string
	Latency  time.Duration
}

type TelemetryEvent struct {
	Seq      int
	Critical bool
	Latency  time.Duration
}

type statsObserver struct {
	pathway.NopObserver
	mu    sync.Mutex
	drops map[string]int
}

func (o *statsObserver) OnDrop(stage string, _ pathway.OverflowPolicy) {
	o.mu.Lock()
	o.drops[stage]++
	o.mu.Unlock()
}

func main() {
	obs := &statsObserver{drops: make(map[string]int)}
	p := pathway.New(pathway.WithObserver(obs))

	packetCh := make(chan RawPacket, 32)
	go func() {
		defer close(packetCh)
		for i := 1; i <= 25; i++ {
			sev := "info"
			if i%5 == 0 {
				sev = "critical"
			}
			packetCh <- RawPacket{
				Seq:      i,
				Severity: sev,
				Latency:  time.Duration(i*3) * time.Millisecond,
			}
		}
	}()

	raw := pathway.FromChan(p, "udp-packets", packetCh)

	decoded := pathway.Map(raw, "decode", func(_ context.Context, pkt RawPacket) (TelemetryEvent, error) {
		return TelemetryEvent{
			Seq:      pkt.Seq,
			Critical: pkt.Severity == "critical",
			Latency:  pkt.Latency,
		}, nil
	}, pathway.Workers(2), pathway.Buffer(16))

	criticalOnly := pathway.Filter(decoded, "critical-only", func(_ context.Context, ev TelemetryEvent) (bool, error) {
		return ev.Critical, nil
	})

	var auditCount, metricsCount, sampleCount int32

	// 1. Critical audit sink: Block policy guarantees zero loss.
	pathway.ToSinkFunc(criticalOnly, "audit-log", func(_ context.Context, ev TelemetryEvent) error {
		atomic.AddInt32(&auditCount, 1)
		fmt.Printf("[audit] critical packet #%d (latency=%v)\n", ev.Seq, ev.Latency)
		return nil
	}, pathway.Buffer(8), pathway.Overflow(pathway.Block))

	// 2. Slow live metrics sink: DropOldest keeps freshest telemetry without stalling audit.
	pathway.ToSinkFunc(decoded, "live-metrics", func(_ context.Context, _ TelemetryEvent) error {
		time.Sleep(12 * time.Millisecond)
		atomic.AddInt32(&metricsCount, 1)
		return nil
	}, pathway.Buffer(2), pathway.Overflow(pathway.DropOldest))

	// 3. Slow debug sampler: DropNewest sheds excess load immediately.
	pathway.ToSinkFunc(decoded, "debug-sampler", func(_ context.Context, _ TelemetryEvent) error {
		time.Sleep(15 * time.Millisecond)
		atomic.AddInt32(&sampleCount, 1)
		return nil
	}, pathway.Buffer(2), pathway.Overflow(pathway.DropNewest))

	if err := p.Run(context.Background()); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("\nSummary: audit=%d (zero loss) | metrics=%d (drops=%d) | sampler=%d (drops=%d)\n",
		auditCount, metricsCount, obs.drops["live-metrics"], sampleCount, obs.drops["debug-sampler"])
}
