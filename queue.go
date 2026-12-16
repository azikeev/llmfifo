package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"
)

type ticket struct {
	seq                    uint64
	uploaded, active       bool
	resolved               chan struct{}
	owner                  owner
	body                   [32]byte
	start                  time.Time
	id                     string
	ready, confirmed, done chan struct{}
}

type queue struct {
	cache         *negativeCache
	stats         queueStats
	sequence      uint64
	priorityReady bool
	changed       chan struct{}
	scheduler     *scheduler
	priority      bool
	reserved      map[string]*reservation
	probes        int
	draining      bool
	mu            sync.Mutex
	pending       map[string]*ticket
	outstanding   map[string]bool
	out           chan *ticket
	failed        chan struct{}
	once          sync.Once
	next          http.Handler
	limit         int
	broker        brokerConfig
	limits        limits
}

func newQueue(n int, l limits, b brokerConfig) *queue {
	return &queue{
		changed: make(chan struct{}), scheduler: newScheduler(),
		reserved:    make(map[string]*reservation),
		pending:     make(map[string]*ticket),
		outstanding: make(map[string]bool),
		out:         make(chan *ticket, 2*n),
		failed:      make(chan struct{}),
		limit:       n, limits: l, broker: b,
	}
}

func (q *queue) stop() { q.once.Do(func() { close(q.failed) }) }

func (q *queue) fail(err error) {
	q.once.Do(func() { slog.Error("broker unavailable", "error", err); close(q.failed) })
}

func (q *queue) register(start time.Time) (*ticket, int) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, 503
	}
	t := &ticket{resolved: make(chan struct{}), id: hex.EncodeToString(b[:]), start: start, ready: make(chan struct{}), confirmed: make(chan struct{}), done: make(chan struct{})}
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.failed:
		return nil, 503
	default:
	}
	if q.draining {
		return nil, 503
	}
	if len(q.pending)+len(q.reserved) >= q.limit || len(q.outstanding) >= cap(q.out) {
		return nil, 429
	}
	q.sequence++
	t.seq = q.sequence
	q.pending[t.id] = t
	q.outstanding[t.id] = true
	// A reservation is retained until acknowledgement, even after cancellation.
	q.out <- t
	return t, 0
}

func (q *queue) release(id string) { q.mu.Lock(); delete(q.outstanding, id); q.mu.Unlock() }

func (q *queue) publisher(send func(string) error, abort func()) {
	for {
		select {
		case <-q.failed:
			return
		case t := <-q.out:
			select {
			case <-q.failed:
				return
			case <-t.done:
				q.release(t.id)
				continue
			case <-t.resolved:
			}
			select {
			case <-q.failed:
				return
			case <-t.done:
				q.release(t.id)
				continue
			default:
			}
			// The timer covers the socket write as well as the publisher confirm.
			timer := time.AfterFunc(q.broker.timeout, func() { q.fail(errors.New("publication deadline exceeded")); abort() })
			err := send(t.id)
			if !timer.Stop() {
				return
			}
			if err != nil {
				q.fail(fmt.Errorf("publish: %w", err))
				return
			}
			close(t.confirmed)
		}
	}
}

func (q *queue) deliver(id string) {
	q.mu.Lock()
	t := q.pending[id]
	if res := q.reserved[id]; res != nil {
		t = res.t
	}
	q.mu.Unlock()
	if t != nil {
		close(t.ready)
		<-t.done
	}
}

func (q *queue) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.ContentLength > q.limits.maxBody {
		http.Error(w, "request body too large", 413)
		return
	}
	if q.cache.reject(w, r) {
		return
	}
	o, eligible := q.ownerOf(r)
	peer := readPeer(r.Header, o)

	var t *ticket
	var status int
	detached := false
	defer func() {
		if t != nil {
			q.finish(t, detached)
			if detached && r.Context().Err() == nil {
				w.WriteHeader(499)
			}
		}
	}()
	// Reserve publication order before reading the body. A retry can still
	// reclaim an existing reservation while the normal queue is full.
	t, status = q.register(start)
	if t == nil {
		if status != 429 || !eligible || !q.probe(o) {
			if status == 429 {
				q.stats.overflows.Add(1)
			}
			http.Error(w, http.StatusText(status), status)
			return
		}
		defer func() { q.mu.Lock(); q.probes--; q.mu.Unlock() }()
	}
	data, err := bufferBody(w, r, q.limits)
	if err != nil {
		var big *http.MaxBytesError
		switch {
		case errors.As(err, &big):
			status = 413

		case errors.Is(err, context.DeadlineExceeded), os.IsTimeout(err):
			status = 408
		default:
			status = 400
		}
		http.Error(w, http.StatusText(status), status)
		return
	}
	drainJSON := shouldDrain(r, data)
	var restored *ticket
	var body [32]byte
	if eligible {
		body = sha256.Sum256(data)
		restored = q.reconcile(r.Context(), t, o, body, start)
	}
	if restored != nil {
		if t != nil {
			q.finish(t, false)
		}
		t = restored
		start = t.start
		q.stats.restores.Add(1)
		slog.Info("queue position restored", "request_id", t.id)
	} else {
		if t == nil {
			q.stats.overflows.Add(1)
			http.Error(w, "queue full", 429)
			return
		}
		q.mu.Lock()
		t.owner = o
		t.body = body
		q.stats.admissions.Add(1)
		t.uploaded = true
		q.refreshPriority()
		close(t.resolved)
		q.mu.Unlock()
	}
	waiting, stopWatching := watchPeer(r.Context(), peer, q.limits)
	defer stopWatching()
	wait := time.NewTimer(time.Until(start.Add(q.limits.wait)))
	defer wait.Stop()
	for _, signal := range []chan struct{}{t.confirmed, t.ready} {
		select {
		case <-q.failed:
			http.Error(w, "broker unavailable", 503)
			return
		case <-waiting.Done():
			detached = eligible
			return
		case <-wait.C:
			q.stats.timeouts.Add(1)
			http.Error(w, "queue timeout", 504)
			return
		case <-signal:
		}
	}
	if waiting.Err() != nil {
		detached = eligible
		return
	}
	select {
	case <-q.failed:
		http.Error(w, "broker unavailable", 503)
		return
	default:
	}
	switch q.scheduler.acquire(waiting, q.priority, q.failed, wait.C) {
	case 499:
		detached = eligible
		return
	case 503:
		http.Error(w, "broker unavailable", 503)
		return
	case 504:
		q.stats.timeouts.Add(1)
		http.Error(w, "queue timeout", 504)
		return
	}
	defer q.scheduler.release()
	if q.cache.reject(w, r) {
		return
	}
	if waiting.Err() == nil && q.limits.peerCheck > 0 && q.limits.trustRealIP && peer.closed() {
		detached = eligible
		return
	}
	if waiting.Err() != nil {
		detached = eligible
		return
	}
	select {
	case <-q.failed:
		http.Error(w, "broker unavailable", 503)
		return
	default:
	}
	if time.Since(start) >= q.limits.wait {
		q.stats.timeouts.Add(1)
		http.Error(w, "queue timeout", 504)
		return
	}
	stopWatching()
	q.mu.Lock()
	t.active = true
	q.notifyRetries()
	q.mu.Unlock()
	active := time.Now()
	q.stats.started.Add(1)
	q.stats.waitNS.Add(uint64(active.Sub(start)))
	parent := r.Context()
	if drainJSON {
		parent = context.WithValue(context.WithoutCancel(parent), clientKey{}, parent)
	}
	ctx, cancel := context.WithTimeout(parent, q.limits.active)
	defer cancel()
	defer func() {
		q.stats.finished.Add(1)
		q.stats.activeNS.Add(uint64(time.Since(active)))
		slog.Info("request finished", "request_id", t.id, "priority", q.priority, "queue_wait_ms", active.Sub(start).Milliseconds(), "processing_ms", time.Since(active).Milliseconds())
	}()
	q.next.ServeHTTP(w, r.WithContext(ctx))
}
