package main

import (
	"context"
	"sync"
	"time"
)

// Both consumers can hold a delivery, but only one handler can own the model.
// A fully uploaded priority head takes precedence before AMQP confirmation.
type scheduler struct {
	mu       sync.Mutex
	busy     bool
	priority int
	changed  chan struct{}
}

func newScheduler() *scheduler { return &scheduler{changed: make(chan struct{})} }

func (s *scheduler) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *scheduler) adjust(delta int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.priority += delta
	if s.priority == 0 {
		s.notify()
	}
}

func (s *scheduler) acquire(ctx context.Context, high bool, failed <-chan struct{}, timeout <-chan time.Time) int {
	for {
		s.mu.Lock()
		if !s.busy && (high || s.priority == 0) {
			s.busy = true
			s.mu.Unlock()
			return 0
		}
		wake := s.changed
		s.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return 499
		case <-failed:
			return 503
		case <-timeout:
			return 504
		}
	}
}

func (s *scheduler) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.busy = false
	s.notify()
}
