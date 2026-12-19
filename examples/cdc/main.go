package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"time"

	"github.com/rizkymiff/pathway"
)

type OutboxRow struct {
	Seq       int64
	Table     string
	RecordID  string
	Operation string
}

type IndexedDoc struct {
	DocID   string
	Index   string
	Payload string
}

// outboxSource simulates a CDC/outbox poller with an initial transient read glitch.
type outboxSource struct {
	rows    []OutboxRow
	idx     int
	glitched bool
}

func (s *outboxSource) Next(ctx context.Context) (OutboxRow, error) {
	if ctx.Err() != nil {
		return OutboxRow{}, io.EOF
	}
	if !s.glitched {
		s.glitched = true
		return OutboxRow{}, pathway.Retryable(errors.New("replica lag timeout"))
	}
	if s.idx >= len(s.rows) {
		// Wait briefly to simulate live polling until graceful shutdown triggers.
		select {
		case <-ctx.Done():
			return OutboxRow{}, io.EOF
		case <-time.After(80 * time.Millisecond):
			return OutboxRow{}, io.EOF
		}
	}
	row := s.rows[s.idx]
	s.idx++
	return row, nil
}

func (s *outboxSource) Close(context.Context) error {
	fmt.Println("[source] closed outbox cursor")
	return nil
}

type elasticSink struct{}

func (elasticSink) Write(_ context.Context, docs []IndexedDoc) error {
	fmt.Printf("[elastic] bulk indexed %d docs: %+v\n", len(docs), docs)
	return nil
}

func (elasticSink) Close(context.Context) error {
	fmt.Println("[elastic] flushed & closed bulk client")
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	p := pathway.New(pathway.WithDrainTimeout(3 * time.Second))

	src := &outboxSource{
		rows: []OutboxRow{
			{Seq: 101, Table: "orders", RecordID: "ORD-1", Operation: "INSERT"},
			{Seq: 102, Table: "orders", RecordID: "ORD-2", Operation: "UPDATE"},
			{Seq: 103, Table: "orders", RecordID: "ORD-3", Operation: "INSERT"},
		},
	}

	events := pathway.FromSource[OutboxRow](p, "outbox-poller", src,
		pathway.SourceRetry(2, pathway.ConstantBackoff(10*time.Millisecond)),
	)

	enriched := pathway.Map(events, "enrich", func(_ context.Context, r OutboxRow) (IndexedDoc, error) {
		return IndexedDoc{
			DocID:   r.RecordID,
			Index:   "idx_" + r.Table,
			Payload: fmt.Sprintf("%s#%d", r.Operation, r.Seq),
		}, nil
	}, pathway.Workers(2), pathway.Buffer(16))

	// Batch up to 10 docs or flush every 50ms (and flush partial batch on shutdown).
	batched := pathway.Batch(enriched, "bulk-window", 10, 50*time.Millisecond)

	pathway.ToSink[[]IndexedDoc](batched, "elasticsearch", elasticSink{},
		pathway.Buffer(8),
		pathway.Overflow(pathway.Block),
	)

	if err := p.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
