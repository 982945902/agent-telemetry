// Package telemetry emits schema-checked events to a loopback OTLP collector.
package telemetry

import (
	"context"
	"errors"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultEndpoint = "http://127.0.0.1:17321/v1/logs"
	batchSize       = 32
)

// Config requires a component token. Endpoint is the full OTLP logs URL.
// Zero QueueSize and Timeout select 256 pending events and one second per request.
type Config struct {
	Component  string
	Version    string
	InstanceID string
	ConfigHash string
	Endpoint   string
	QueueSize  int
	Timeout    time.Duration
}

// ErrExport indicates that at least one accepted batch could not be delivered.
var ErrExport = errors.New("telemetry: export failed")

// Client is safe for concurrent use. Close it to release the worker and its transport.
type Client struct {
	endpoint string
	resource []attribute
	http     *http.Client
	queue    chan logRecord
	done     chan struct{}
	cancel   context.CancelFunc
	dropped  atomic.Uint64

	mu        sync.Mutex
	closed    bool
	accepted  uint64
	completed uint64
	failed    bool
	progress  chan struct{}
}

// New starts a worker without contacting the collector. An explicit endpoint
// overrides AGENT_TELEMETRY_ENDPOINT. Only literal HTTP loopback URLs are accepted.
func New(cfg Config) (*Client, error) {
	if cfg.Endpoint == "" {
		cfg.Endpoint = os.Getenv("AGENT_TELEMETRY_ENDPOINT")
		if cfg.Endpoint == "" {
			cfg.Endpoint = defaultEndpoint
		}
	}
	if cfg.Version == "" {
		cfg.Version = "unknown"
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 256
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = time.Second
	}
	if !validEndpoint(cfg.Endpoint) || !token(cfg.Component) || !token(cfg.Version) ||
		(cfg.InstanceID != "" && !token(cfg.InstanceID)) || (cfg.ConfigHash != "" && !token(cfg.ConfigHash)) ||
		cfg.QueueSize < 1 || cfg.QueueSize > 65536 || cfg.Timeout < 0 || cfg.Timeout > 30*time.Second {
		return nil, errors.New("telemetry: invalid configuration")
	}
	if cfg.InstanceID == "" {
		var err error
		cfg.InstanceID, err = randomID()
		if err != nil {
			return nil, errors.New("telemetry: instance ID unavailable")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		endpoint: cfg.Endpoint,
		resource: resourceAttributes(cfg),
		http:     localHTTPClient(cfg.Timeout),
		queue:    make(chan logRecord, cfg.QueueSize),
		done:     make(chan struct{}),
		cancel:   cancel,
	}
	go c.run(ctx)
	return c, nil
}

// Event validates and snapshots fields, returning immediately if the queue is full.
// True indicates acceptance into the local queue, not delivery.
func (c *Client) Event(ctx context.Context, name string, fields map[string]any) bool {
	if c == nil {
		return false
	}
	if len(c.queue) == cap(c.queue) {
		c.dropped.Add(1)
		return false
	}
	record, ok := makeRecord(fromContext(ctx), name, fields)
	if !ok {
		c.dropped.Add(1)
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || len(c.queue) == cap(c.queue) {
		c.dropped.Add(1)
		return false
	}
	// Other senders and Close hold the same lock. The reader can only free space.
	c.queue <- record
	c.accepted++
	return true
}

// Dropped counts rejected events and accepted events lost during export.
func (c *Client) Dropped() uint64 {
	if c == nil {
		return 0
	}
	return c.dropped.Load()
}

func (c *Client) run(ctx context.Context) {
	defer close(c.done)
	defer c.cancel()
	defer c.http.CloseIdleConnections()
	batch := make([]logRecord, 0, batchSize)
	for first := range c.queue {
		batch = append(batch, first)
		// There is one reader. Pull only records already buffered, without a timer.
		for range min(len(c.queue), batchSize-1) {
			batch = append(batch, <-c.queue)
		}
		lost := len(batch)
		if ctx.Err() == nil {
			lost = c.export(ctx, batch)
		}
		count := uint64(len(batch))
		clear(batch)
		batch = batch[:0]
		c.mu.Lock()
		if lost > 0 {
			c.dropped.Add(uint64(lost))
			c.failed = true
		}
		c.completed += count
		if c.progress != nil {
			close(c.progress)
			c.progress = nil
		}
		c.mu.Unlock()
	}
}

func waitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); !ok {
		return context.WithTimeout(ctx, 5*time.Second)
	}
	return context.WithCancel(ctx)
}

// Flush waits for events accepted before the call. A timeout leaves the worker running.
// Flush and Close report ErrExport if any accepted batch has failed since New.
func (c *Client) Flush(ctx context.Context) error {
	if c == nil || c.done == nil {
		return nil
	}
	ctx, cancel := waitContext(ctx)
	defer cancel()
	c.mu.Lock()
	target := c.accepted
	for c.completed < target {
		if c.progress == nil {
			c.progress = make(chan struct{})
		}
		progress := c.progress
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-progress:
		}
		c.mu.Lock()
	}
	failed := c.failed
	c.mu.Unlock()
	if failed {
		return ErrExport
	}
	return nil
}

// Close stops acceptance and drains the queue. Expiring the context cancels
// outstanding exports. Flush and Close default to a five-second wait without a deadline.
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.done == nil {
		return nil
	}
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		close(c.queue)
	}
	c.mu.Unlock()
	ctx, cancel := waitContext(ctx)
	defer cancel()
	select {
	case <-c.done:
		if c.failed {
			return ErrExport
		}
		return nil
	case <-ctx.Done():
		c.cancel()
		return ctx.Err()
	}
}
