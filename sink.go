package querywatch

import (
	"sync"
	"sync/atomic"
	"time"
)

const defaultQueueSize = 256

// SinkConfig configures an AsyncSink.
type SinkConfig struct {
	QueueSize int
	Write     func(Alert) error
	OnError   func(error)
}

// AsyncSink buffers alerts in memory and writes them on a background goroutine.
type AsyncSink struct {
	ch      chan Alert
	write   func(Alert) error
	onError func(error)
	dropped atomic.Int64

	mu     sync.RWMutex
	closed bool
	done   chan struct{}
}

// NewAsyncSink creates and starts an AsyncSink. Returns nil if cfg.Write is nil.
func NewAsyncSink(cfg SinkConfig) *AsyncSink {
	if cfg.Write == nil {
		return nil
	}
	size := cfg.QueueSize
	if size <= 0 {
		size = defaultQueueSize
	}
	s := &AsyncSink{
		ch:      make(chan Alert, size),
		write:   cfg.Write,
		onError: cfg.OnError,
		done:    make(chan struct{}),
	}
	go s.run()
	return s
}

func (s *AsyncSink) run() {
	defer close(s.done)
	for a := range s.ch {
		if err := s.write(a); err != nil && s.onError != nil {
			s.onError(err)
		}
	}
}

// Enqueue queues an alert without blocking, dropping it when full or closed.
func (s *AsyncSink) Enqueue(a Alert) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return false
	}
	select {
	case s.ch <- a:
		s.mu.RUnlock()
		return true
	default:
		s.mu.RUnlock()
		s.dropped.Add(1)
		return false
	}
}

// Dropped returns the number of alerts dropped due to a full queue.
func (s *AsyncSink) Dropped() int64 {
	if s == nil {
		return 0
	}
	return s.dropped.Load()
}

// Clear drains queued alerts and resets the dropped counter.
func (s *AsyncSink) Clear() {
	if s == nil {
		return
	}
	for {
		select {
		case <-s.ch:
		default:
			s.dropped.Store(0)
			return
		}
	}
}

// Close stops accepting alerts and waits for queued alerts to flush.
func (s *AsyncSink) Close() {
	s.CloseWithTimeout(0)
}

// CloseWithTimeout stops accepting alerts and waits up to wait (or forever when <= 0).
func (s *AsyncSink) CloseWithTimeout(wait time.Duration) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
	} else {
		s.closed = true
		close(s.ch)
		s.mu.Unlock()
	}
	if wait <= 0 {
		<-s.done
		return
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-s.done:
	case <-t.C:
	}
}
