# pathway

> *Typed streaming data pipelines for Go — zero external dependencies, honest backpressure, deterministic shutdown.*

[![CI](https://github.com/rizkymiff/pathway/actions/workflows/ci.yml/badge.svg)](https://github.com/rizkymiff/pathway/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/rizkymiff/pathway.svg)](https://pkg.go.dev/github.com/rizkymiff/pathway)
[![Go Version](https://img.shields.io/badge/Go-1.18%2B-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-18181b?style=flat-square)](./LICENSE)

`pathway` is a lightweight, zero-dependency Go 1.18+ library for building production in-process streaming pipelines—payment webhook ingestion, CDC/outbox relays, and multi-sink telemetry fan-out—without goroutine leaks or raw channel boilerplate.

---

## Why `pathway`?

- **Leak-free DAG lifecycle**: No goroutines spawn until `p.Run(ctx)` validates the graph and starts stages in reverse topological order (`sinks → transforms → sources`).
- **Deterministic graceful shutdown**: On `ctx.Done()` (`SIGTERM`), sources stop immediately while in-flight items drain, open `Batch` windows flush, and `Closer` resources close within `DrainTimeout` (returning `nil` on clean drain, `ErrDrainTimeout` on forced abort).
- **Explicit error taxonomy**: Separate `Retryable(err)` (with backoff), `Permanent(err)` (poison pill → `DLQ`), and unclassified fatal errors—no silent data drops.
- **Honest backpressure & fan-out**: Every consumer edge owns a bounded ring-buffer queue (`Buffer(n)`) and `OverflowPolicy` (`Block`, `DropOldest`, `DropNewest`). A slow `DropOldest` metrics sink never stalls a `Block` ledger/audit sink.
- **Zero-dependency observability**: Plug Prometheus, OpenTelemetry, Grafana, or Kibana via the lightweight `Observer` interface.
- **Low resource overhead**: Fixed worker pools, single-lock bounded queues, zero reflection on the hot path, zero timer allocations in size-only `Batch` mode (`maxWait <= 0`), and compact slice copies on small partial flushes.

---

## Install

```bash
go get github.com/rizkymiff/pathway
```

---

## Quickstart

```go
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/rizkymiff/pathway"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	p := pathway.New(
		pathway.WithDrainTimeout(10 * time.Second),
	)

	raw := pathway.FromSource[RawWebhook](p, "webhook", webhookSrc,
		pathway.SourceRetry(3, pathway.ConstantBackoff(50*time.Millisecond)),
	)

	verified := pathway.Map(raw, "verify", verifyWebhook,
		pathway.Workers(8),
		pathway.Buffer(64),
		pathway.Retry(3, pathway.ExponentialBackoff(50*time.Millisecond, 2*time.Second)),
		pathway.DLQ(sendToDeadLetter),
	)

	// Flush ledger batches every 100 items or 500ms (and flush partial batch on SIGTERM).
	batched := pathway.Batch(verified, "ledger-batch", 100, 500*time.Millisecond)

	// Fan-out: ledger applies backpressure; metrics drops oldest under load.
	pathway.ToSink[[]VerifiedEvent](batched, "ledger", ledgerSink,
		pathway.Buffer(16),
		pathway.Overflow(pathway.Block),
	)
	pathway.ToSinkFunc(verified, "metrics", recordMetric,
		pathway.Buffer(128),
		pathway.Overflow(pathway.DropOldest),
	)

	if err := p.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
```

---

## API Overview

| Category | Primitives |
| :--- | :--- |
| **Pipeline** | `New(WithObserver, WithDrainTimeout)`, `(*Pipeline).Run(ctx)` |
| **Sources** | `FromSource[T]` (+ `SourceRetry`), `FromChan[T]`, `FromSlice[T]` |
| **Transforms** | `Map[A, B]`, `Filter[T]`, `Batch[T](in, name, maxSize, maxWait)` |
| **Sinks & DX** | `ToSink[T]`, `ToSinkFunc[T]`, `Collect[T]` |
| **Stage Options** | `Workers(n)`, `Buffer(n)`, `Overflow(Block \| DropOldest \| DropNewest)`, `Retry(maxRetries, backoff)`, `DLQ[T](fn)` |
| **Backoff** | `ConstantBackoff(d)`, `ExponentialBackoff(initial, max)` |

---

## Error Taxonomy

| Error Type | Helper | Behavior |
| :--- | :--- | :--- |
| **Poison Pill** | `pathway.Permanent(err)` | Takes precedence over `Retryable`. Skips retry → routed to `DLQ` (if set), else fatal. |
| **Transient** | `pathway.Retryable(err)` | Retried up to `Retry(maxRetries, backoff)` (`1 + maxRetries` attempts). If exhausted → `DLQ` (if set), else fatal. |
| **Unclassified** | plain `error` | **Fatal** immediately (prevents accidental silent data loss). |
| **Panic** | `panic(...)` | Recovered into a fatal error naming the stage; triggers clean shutdown. |

> **Fan-out note:** When multiple consumers attach to the same `Stream[T]`, each consumer receives the same item value. Treat shared reference types (such as slices emitted by `Batch`) as read-only downstream.

---

## Observability

Embed `pathway.NopObserver` to hook only the events you need:

```go
type metricsObserver struct {
	pathway.NopObserver
}

func (metricsObserver) OnEnqueue(stage string, depth int) { /* gauge */ }
func (metricsObserver) OnProcess(m pathway.Meta, err error) { /* histogram / counter */ }
func (metricsObserver) OnRetry(m pathway.Meta, err error, delay time.Duration) { /* counter */ }
func (metricsObserver) OnDLQ(m pathway.Meta, err error) { /* counter */ }
func (metricsObserver) OnDrop(stage string, p pathway.OverflowPolicy) { /* counter */ }
```

---

## Examples

Runnable end-to-end examples live under [`examples/`](./examples):

- [`examples/webhook`](./examples/webhook/main.go) — Payment / H2H webhook ingestion with signature verification, retry/DLQ, ledger batching, and fan-out (`Block` + `DropOldest`).
- [`examples/cdc`](./examples/cdc/main.go) — CDC / outbox relay with `SourceRetry`, enrichment, time+size bulk windowing, and graceful `Closer` shutdown.
- [`examples/telemetry`](./examples/telemetry/main.go) — High-throughput packet fan-out combining `Block` (audit), `DropOldest` (metrics), and `DropNewest` (debug sampler).

```bash
go run ./examples/webhook
go run ./examples/cdc
go run ./examples/telemetry
```

---

## Verification & Benchmark

```bash
go vet ./...
go test -race -count=1 ./...
go test -bench=. -benchmem -run=^$ ./...
```

Reference benchmark (`FromSlice(1000) -> Map(Workers(2)) -> Batch(64) -> ToSinkFunc`, Go 1.18, AMD Ryzen 5 3500U):

```text
BenchmarkPipeline_Throughput-8   2014   674316 ns/op   13999 B/op   83 allocs/op
```

---

## License

MIT © [Achmad Miftahul Rizqi](https://github.com/rizkymiff)
