package pathway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rizkymiff/pathway/internal/queue"
)

// Source produces items of type T until it returns io.EOF or an error.
type Source[T any] interface {
	Next(ctx context.Context) (T, error)
}

// Sink consumes items of type T at the end of a pipeline.
type Sink[T any] interface {
	Write(ctx context.Context, item T) error
}

// SinkFunc adapts a plain function into a Sink[T].
type SinkFunc[T any] func(ctx context.Context, item T) error

// Write calls f(ctx, item).
func (f SinkFunc[T]) Write(ctx context.Context, item T) error {
	return f(ctx, item)
}

// Closer may optionally be implemented by any Source or Sink to release
// external resources during ordered shutdown.
type Closer interface {
	Close(ctx context.Context) error
}

type nodeKind int

const (
	nodeSource nodeKind = iota
	nodeTransform
	nodeSink
)

type pipelineNode struct {
	name          string
	kind          nodeKind
	hasDownstream func() bool
	validate      func() error
	start         func(rc *runContext)
	closer        Closer
}

// Pipeline owns a static DAG of typed sources, transform stages, and sinks.
// No goroutines are spawned until Run is called.
type Pipeline struct {
	cfg   pipelineConfig
	mu    sync.Mutex
	nodes []*pipelineNode
	ran   bool
}

// New creates a new Pipeline with the given options.
func New(opts ...PipelineOption) *Pipeline {
	cfg := defaultPipelineConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Pipeline{cfg: cfg}
}

func (p *Pipeline) registerNode(n *pipelineNode) {
	p.mu.Lock()
	p.nodes = append(p.nodes, n)
	p.mu.Unlock()
}

func (p *Pipeline) uniqueNodeNameLocked(base string) string {
	exists := func(name string) bool {
		for _, n := range p.nodes {
			if n.name == name {
				return true
			}
		}
		return false
	}
	if !exists(base) {
		return base
	}
	for i := 1; ; i++ {
		name := fmt.Sprintf("%s#%d", base, i)
		if !exists(name) {
			return name
		}
	}
}

type consumerEdge[T any] struct {
	stageName string
	policy    OverflowPolicy
	queue     *queue.Queue[T]
}

// Stream is a typed handle representing the output of a source or transform stage.
// Multiple downstream stages or sinks may attach to the same Stream for automatic fan-out.
type Stream[T any] struct {
	pipeline  *Pipeline
	mu        sync.Mutex
	consumers []consumerEdge[T]
}

func newStream[T any](p *Pipeline) *Stream[T] {
	return &Stream[T]{pipeline: p}
}

func toQueuePolicy(p OverflowPolicy) queue.Policy {
	switch p {
	case DropOldest:
		return queue.DropOldest
	case DropNewest:
		return queue.DropNewest
	default:
		return queue.Block
	}
}

func (s *Stream[T]) addConsumer(stageName string, capacity int, policy OverflowPolicy) *queue.Queue[T] {
	q := queue.New[T](capacity, toQueuePolicy(policy))
	s.mu.Lock()
	s.consumers = append(s.consumers, consumerEdge[T]{
		stageName: stageName,
		policy:    policy,
		queue:     q,
	})
	s.mu.Unlock()
	return q
}

func (s *Stream[T]) consumerCount() int {
	s.mu.Lock()
	n := len(s.consumers)
	s.mu.Unlock()
	return n
}

func (s *Stream[T]) emit(rc *runContext, item T) bool {
	for i := range s.consumers {
		edge := &s.consumers[i]
		depth, dropped, ok := edge.queue.Push(item, rc.abortCh)
		if !ok {
			return false
		}
		if dropped {
			rc.obs.OnDrop(edge.stageName, edge.policy)
		} else {
			rc.obs.OnEnqueue(edge.stageName, depth)
		}
	}
	return true
}

func (s *Stream[T]) closeAll() {
	for i := range s.consumers {
		s.consumers[i].queue.Close()
	}
}

type runContext struct {
	sourceCtx    context.Context
	cancelSource context.CancelFunc
	workCtx      context.Context
	cancelWork   context.CancelFunc
	abortCh      <-chan struct{}
	obs          Observer

	wg sync.WaitGroup

	fatalOnce sync.Once
	fatalErr  error

	drainTimedOut int32
}

func (rc *runContext) fail(err error) {
	if err == nil {
		return
	}
	// Once drain has timed out, preserve ErrDrainTimeout over any teardown errors.
	if atomic.LoadInt32(&rc.drainTimedOut) == 1 {
		return
	}
	rc.fatalOnce.Do(func() {
		rc.fatalErr = err
		rc.cancelSource()
		rc.cancelWork()
	})
}

func (rc *runContext) recoverPanic(stage string) {
	if r := recover(); r != nil {
		rc.fail(fmt.Errorf("pathway: stage %q panicked: %v", stage, r))
	}
}

func (p *Pipeline) validateLocked() error {
	if len(p.nodes) == 0 {
		return fmt.Errorf("%w: pipeline has no stages", ErrInvalidPipeline)
	}
	if p.cfg.drainTimeout < 0 {
		return fmt.Errorf("%w: drain timeout must be >= 0", ErrInvalidPipeline)
	}

	seenNames := make(map[string]struct{}, len(p.nodes))
	sourceCount := 0
	sinkCount := 0

	for _, n := range p.nodes {
		if n.name == "" {
			return fmt.Errorf("%w: stage name must not be empty", ErrInvalidPipeline)
		}
		if _, exists := seenNames[n.name]; exists {
			return fmt.Errorf("%w: duplicate stage name %q", ErrInvalidPipeline, n.name)
		}
		seenNames[n.name] = struct{}{}

		switch n.kind {
		case nodeSource:
			sourceCount++
		case nodeSink:
			sinkCount++
		}

		if n.validate != nil {
			if err := n.validate(); err != nil {
				return err
			}
		}
	}

	for _, n := range p.nodes {
		if n.kind != nodeSink && (n.hasDownstream == nil || !n.hasDownstream()) {
			return fmt.Errorf("%w: stage %q has no downstream consumer or sink", ErrInvalidPipeline, n.name)
		}
	}

	if sourceCount == 0 {
		return fmt.Errorf("%w: pipeline has no sources", ErrInvalidPipeline)
	}
	if sinkCount == 0 {
		return fmt.Errorf("%w: pipeline has no sinks", ErrInvalidPipeline)
	}
	return nil
}

func validateStageConfig(name string, cfg stageConfig, inputType reflect.Type) error {
	if cfg.workers < 1 {
		return fmt.Errorf("%w: stage %q workers must be >= 1", ErrInvalidPipeline, name)
	}
	if cfg.buffer < 0 {
		return fmt.Errorf("%w: stage %q buffer must be >= 0", ErrInvalidPipeline, name)
	}
	if cfg.overflow != Block && cfg.overflow != DropOldest && cfg.overflow != DropNewest {
		return fmt.Errorf("%w: stage %q invalid overflow policy %d", ErrInvalidPipeline, name, cfg.overflow)
	}
	if cfg.buffer == 0 && cfg.overflow != Block {
		return fmt.Errorf("%w: stage %q buffer(0) is only valid with Overflow(Block)", ErrInvalidPipeline, name)
	}
	if cfg.maxRetries < 0 {
		return fmt.Errorf("%w: stage %q retries must be >= 0", ErrInvalidPipeline, name)
	}
	if cfg.dlq != nil && inputType != nil && cfg.dlq.itemType != inputType {
		return fmt.Errorf("%w: stage %q DLQ expects type %v, but stage input is %v",
			ErrInvalidPipeline, name, cfg.dlq.itemType, inputType)
	}
	return nil
}

// Run validates the pipeline, executes all stages, and blocks until completion,
// graceful shutdown (returning nil if drained within DrainTimeout or ErrDrainTimeout
// otherwise), or the first fatal error.
func (p *Pipeline) Run(ctx context.Context) error {
	p.mu.Lock()
	if p.ran {
		p.mu.Unlock()
		return ErrAlreadyRun
	}
	if err := p.validateLocked(); err != nil {
		p.mu.Unlock()
		return err
	}
	p.ran = true
	nodes := append([]*pipelineNode(nil), p.nodes...)
	cfg := p.cfg
	p.mu.Unlock()

	sourceCtx, cancelSource := context.WithCancel(context.Background())
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelSource()
	defer cancelWork()

	rc := &runContext{
		sourceCtx:    sourceCtx,
		cancelSource: cancelSource,
		workCtx:      workCtx,
		cancelWork:   cancelWork,
		abortCh:      workCtx.Done(),
		obs:          cfg.observer,
	}

	// If caller's ctx is already cancelled, cancel sources before starting them
	// so they ingest zero items.
	if ctx.Err() != nil {
		cancelSource()
	}

	// Start in reverse order: sinks -> transforms -> sources so consumers are ready.
	for i := len(nodes) - 1; i >= 0; i-- {
		if nodes[i].kind != nodeSource {
			nodes[i].start(rc)
		}
	}
	for i := range nodes {
		if nodes[i].kind == nodeSource {
			nodes[i].start(rc)
		}
	}

	done := make(chan struct{})
	go func() {
		rc.wg.Wait()
		close(done)
	}()

	var timedOut bool
	select {
	case <-done:
	case <-ctx.Done():
		// Graceful shutdown: stop sources immediately, let downstream drain within DrainTimeout.
		cancelSource()
		if cfg.drainTimeout == 0 {
			atomic.StoreInt32(&rc.drainTimedOut, 1)
			cancelWork()
			<-done
			timedOut = true
		} else {
			timer := time.NewTimer(cfg.drainTimeout)
			select {
			case <-done:
				timer.Stop()
			case <-timer.C:
				atomic.StoreInt32(&rc.drainTimedOut, 1)
				cancelWork()
				<-done
				timedOut = true
			}
		}
	}

	// Close resources in reverse registration order with a fresh bounded context.
	closeTimeout := cfg.drainTimeout
	if closeTimeout <= 0 {
		closeTimeout = defaultDrainTimeout
	}
	closeCtx, cancelClose := context.WithTimeout(context.Background(), closeTimeout)
	defer cancelClose()

	var closeErr error
	for i := len(nodes) - 1; i >= 0; i-- {
		if nodes[i].closer != nil {
			if err := nodes[i].closer.Close(closeCtx); err != nil && closeErr == nil {
				closeErr = err
			}
		}
	}

	if rc.fatalErr != nil {
		return rc.fatalErr
	}
	if timedOut {
		return ErrDrainTimeout
	}
	return closeErr
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// execStageItem runs fn with retry, backoff, observer hooks, and DLQ routing.
// Returns (output, emitted, fatalErr).
func execStageItem[A, B any](
	rc *runContext,
	stageName string,
	cfg stageConfig,
	item A,
	queueDepth int,
	fn func(context.Context, A) (B, error),
) (B, bool, error) {
	var zero B
	backoff := cfg.backoff
	if backoff == nil {
		backoff = ConstantBackoff(0)
	}

	maxAttempts := 1 + cfg.maxRetries
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		start := time.Now()
		out, err := fn(rc.workCtx, item)
		meta := Meta{
			Stage:      stageName,
			Attempt:    attempt,
			Duration:   time.Since(start),
			QueueDepth: queueDepth,
		}
		rc.obs.OnProcess(meta, err)
		if err == nil {
			return out, true, nil
		}
		if rc.workCtx.Err() != nil && errors.Is(err, rc.workCtx.Err()) {
			return zero, false, rc.workCtx.Err()
		}

		// Permanent takes precedence over Retryable so callers can override transient errors.
		if isPermanent(err) {
			return zero, false, routeDLQ(rc, cfg.dlq, item, err, meta)
		}

		if isRetryable(err) {
			if attempt < maxAttempts {
				delay := backoff(attempt)
				rc.obs.OnRetry(meta, err, delay)
				if !sleepWithContext(rc.workCtx, delay) {
					return zero, false, rc.workCtx.Err()
				}
				continue
			}
			return zero, false, routeDLQ(rc, cfg.dlq, item, err, meta)
		}

		// Unclassified error is fatal by default.
		return zero, false, err
	}

	return zero, false, nil
}

func routeDLQ[T any](rc *runContext, dlq *dlqBinding, item T, err error, meta Meta) error {
	if dlq == nil {
		return err
	}
	rc.obs.OnDLQ(meta, err)
	return dlq.invoke(rc.workCtx, item, err, meta)
}

// FromSource registers a Source[T] on p and returns its typed output Stream[T].
func FromSource[T any](p *Pipeline, name string, src Source[T], opts ...SourceOption) *Stream[T] {
	var cfg sourceConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	out := newStream[T](p)
	var closer Closer
	if c, ok := any(src).(Closer); ok {
		closer = c
	}

	node := &pipelineNode{
		name:          name,
		kind:          nodeSource,
		hasDownstream: func() bool { return out.consumerCount() > 0 },
		closer:        closer,
		validate: func() error {
			if src == nil {
				return fmt.Errorf("%w: source %q must not be nil", ErrInvalidPipeline, name)
			}
			if cfg.maxRetries < 0 {
				return fmt.Errorf("%w: source %q retries must be >= 0", ErrInvalidPipeline, name)
			}
			return nil
		},
		start: func(rc *runContext) {
			rc.wg.Add(1)
			go func() {
				defer rc.wg.Done()
				defer out.closeAll()
				defer rc.recoverPanic(name)

				backoff := cfg.backoff
				if backoff == nil {
					backoff = ConstantBackoff(0)
				}
				maxAttempts := 1 + cfg.maxRetries

				for {
					if rc.sourceCtx.Err() != nil {
						return
					}

					var item T
					var err error
					for attempt := 1; attempt <= maxAttempts; attempt++ {
						start := time.Now()
						item, err = src.Next(rc.sourceCtx)
						if errors.Is(err, io.EOF) {
							return
						}
						if err == nil {
							rc.obs.OnProcess(Meta{
								Stage:    name,
								Attempt:  attempt,
								Duration: time.Since(start),
							}, nil)
							break
						}
						if rc.sourceCtx.Err() != nil {
							return
						}
						meta := Meta{
							Stage:    name,
							Attempt:  attempt,
							Duration: time.Since(start),
						}
						rc.obs.OnProcess(meta, err)
						if !isPermanent(err) && isRetryable(err) && attempt < maxAttempts {
							delay := backoff(attempt)
							rc.obs.OnRetry(meta, err, delay)
							if !sleepWithContext(rc.sourceCtx, delay) {
								return
							}
							continue
						}
						rc.fail(err)
						return
					}

					if !out.emit(rc, item) {
						return
					}
				}
			}()
		},
	}

	p.registerNode(node)
	return out
}

type chanSource[T any] struct {
	ch <-chan T
}

func (s *chanSource[T]) Next(ctx context.Context) (T, error) {
	var zero T
	select {
	case <-ctx.Done():
		return zero, io.EOF
	case v, ok := <-s.ch:
		if !ok {
			return zero, io.EOF
		}
		return v, nil
	}
}

// FromChan registers a channel as a Source[T] on p.
func FromChan[T any](p *Pipeline, name string, ch <-chan T) *Stream[T] {
	return FromSource[T](p, name, &chanSource[T]{ch: ch})
}

type sliceSource[T any] struct {
	items []T
	idx   int
}

func (s *sliceSource[T]) Next(ctx context.Context) (T, error) {
	var zero T
	if ctx.Err() != nil || s.idx >= len(s.items) {
		return zero, io.EOF
	}
	v := s.items[s.idx]
	s.idx++
	return v, nil
}

// FromSlice registers an in-memory slice as a Source[T] on p.
func FromSlice[T any](p *Pipeline, name string, items []T) *Stream[T] {
	return FromSource[T](p, name, &sliceSource[T]{items: items})
}

func newSinkNode[T any](in *Stream[T], name string, sink Sink[T], cfg stageConfig) *pipelineNode {
	var inQ *queue.Queue[T]
	if in != nil && cfg.buffer >= 0 {
		inQ = in.addConsumer(name, cfg.buffer, cfg.overflow)
	}

	var closer Closer
	if c, ok := any(sink).(Closer); ok {
		closer = c
	}

	inputType := reflect.TypeOf((*T)(nil)).Elem()
	return &pipelineNode{
		name:   name,
		kind:   nodeSink,
		closer: closer,
		validate: func() error {
			if sink == nil {
				return fmt.Errorf("%w: sink %q must not be nil", ErrInvalidPipeline, name)
			}
			return validateStageConfig(name, cfg, inputType)
		},
		start: func(rc *runContext) {
			for w := 0; w < cfg.workers; w++ {
				rc.wg.Add(1)
				go func() {
					defer rc.wg.Done()
					defer rc.recoverPanic(name)

					for {
						item, depth, ok := inQ.Pop(rc.abortCh)
						if !ok {
							return
						}
						_, _, err := execStageItem[T, struct{}](rc, name, cfg, item, depth, func(ctx context.Context, v T) (struct{}, error) {
							return struct{}{}, sink.Write(ctx, v)
						})
						if err != nil {
							rc.fail(err)
							return
						}
					}
				}()
			}
		},
	}
}

// ToSink attaches a Sink[T] to in using the provided StageOptions.
func ToSink[T any](in *Stream[T], name string, sink Sink[T], opts ...StageOption) {
	cfg := defaultStageConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	node := newSinkNode(in, name, sink, cfg)
	if in != nil && in.pipeline != nil {
		in.pipeline.registerNode(node)
	}
}

// ToSinkFunc attaches a function as a Sink[T] to in without requiring a Sink wrapper.
func ToSinkFunc[T any](in *Stream[T], name string, fn func(context.Context, T) error, opts ...StageOption) {
	var sink Sink[T]
	if fn != nil {
		sink = SinkFunc[T](fn)
	}
	ToSink[T](in, name, sink, opts...)
}

// Collect attaches an in-memory collector sink to in, runs in's Pipeline,
// and returns all collected items.
func Collect[T any](ctx context.Context, in *Stream[T]) ([]T, error) {
	if in == nil || in.pipeline == nil {
		return nil, fmt.Errorf("%w: collect input stream must not be nil", ErrInvalidPipeline)
	}
	var mu sync.Mutex
	var out []T
	var sink Sink[T] = SinkFunc[T](func(_ context.Context, v T) error {
		mu.Lock()
		out = append(out, v)
		mu.Unlock()
		return nil
	})

	in.pipeline.mu.Lock()
	if in.pipeline.ran {
		in.pipeline.mu.Unlock()
		return nil, ErrAlreadyRun
	}
	sinkName := in.pipeline.uniqueNodeNameLocked("_collect")
	in.pipeline.nodes = append(in.pipeline.nodes, newSinkNode(in, sinkName, sink, defaultStageConfig()))
	in.pipeline.mu.Unlock()

	if err := in.pipeline.Run(ctx); err != nil {
		return nil, err
	}
	return out, nil
}
