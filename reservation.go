package main

import (
	"context"
	"net"
	"net/http"
	"net/netip"
	"time"
)

// IP identifies the client. A separate fingerprint prevents a different
// request from the same address from taking a detached ticket.
type owner struct {
	ip netip.Addr
}
type reservation struct {
	t     *ticket
	until time.Time
	timer *time.Timer
}

func (q *queue) ownerOf(r *http.Request) (owner, bool) {
	if q.limits.retry == 0 || r.Method != http.MethodPost {
		return owner{}, false
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return owner{}, false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return owner{}, false
	}
	if q.limits.trustRealIP {
		if !addr.IsLoopback() || len(r.Header.Values("X-Real-IP")) != 1 {
			return owner{}, false
		}
		addr, err = netip.ParseAddr(r.Header.Get("X-Real-IP"))
		if err != nil || addr.Zone() != "" {
			return owner{}, false
		}
	}
	return owner{addr.Unmap()}, true
}

// Only likely retries need the body fingerprint before admission. Bound these
// uploads separately so a retry can reclaim its own slot even at capacity.
func (q *queue) probe(o owner) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.draining || q.probes >= q.limit {
		return false
	}
	if q.limits.grace > 0 {
		for _, t := range q.pending {
			if t.uploaded && !t.active && t.owner == o {
				q.probes++
				return true
			}
		}
	}
	for _, res := range q.reserved {
		if res.t.owner == o {
			q.probes++
			return true
		}
	}
	return false
}
func (q *queue) claim(o owner, body [32]byte) *ticket {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.claimLocked(nil, o, body)
}
func (q *queue) claimLocked(self *ticket, o owner, body [32]byte) *ticket {
	var best *reservation
	for _, res := range q.reserved {
		// A slower upload must never trade its FIFO position for a later one.
		if self != nil && res.t.seq >= self.seq {
			continue
		}
		if res.t.owner == o && res.t.body == body && time.Now().Before(res.until) && (best == nil || res.t.seq < best.t.seq) {
			best = res
		}
	}
	if best == nil {
		return nil
	}
	best.timer.Stop()
	t := best.t
	delete(q.reserved, t.id)
	q.pending[t.id] = t
	return t
}
func (q *queue) finish(t *ticket, detached bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.pending, t.id)
	q.refreshPriority()
	defer q.notifyRetries()
	expiry := time.Now().Add(q.limits.retry)
	if end := t.start.Add(q.limits.wait); end.Before(expiry) {
		expiry = end
	}
	if !detached || q.draining || !time.Now().Before(expiry) {
		close(t.done)
		return
	}
	res := &reservation{t: t, until: expiry}
	q.reserved[t.id] = res
	res.timer = time.AfterFunc(time.Until(expiry), func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.reserved[t.id] == res {
			delete(q.reserved, t.id)
			close(t.done)
		}
	})
}
func (q *queue) drainReservations() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.draining = true
	for id, res := range q.reserved {
		res.timer.Stop()
		close(res.t.done)
		delete(q.reserved, id)
	}
}

// Called under q.mu. Only the first live priority ticket can block normal
// dispatch. A complete upload behind an incomplete one cannot jump FIFO.
func (q *queue) refreshPriority() {
	if !q.priority {
		return
	}
	var head *ticket
	for _, t := range q.pending {
		if head == nil || t.seq < head.seq {
			head = t
		}
	}
	ready := head != nil && head.uploaded
	if ready != q.priorityReady {
		q.priorityReady = ready
		if ready {
			q.scheduler.adjust(1)
		} else {
			q.scheduler.adjust(-1)
		}
	}
}

func (q *queue) notifyRetries() {
	if q.limits.retry == 0 || q.limits.grace == 0 {
		return
	}
	close(q.changed)
	q.changed = make(chan struct{})
}

// A matching live request is never displaced. Keep the provisional FIFO
// position while waiting for the original handler to observe cancellation.
func (q *queue) reconcile(ctx context.Context, self *ticket, o owner, body [32]byte, start time.Time) *ticket {
	end := time.Now().Add(q.limits.grace)
	if limit := start.Add(q.limits.wait); limit.Before(end) {
		end = limit
	}
	for {
		q.mu.Lock()
		restored := q.claimLocked(self, o, body)
		if restored != nil || q.limits.grace == 0 || q.draining {
			q.mu.Unlock()
			return restored
		}
		var match bool
		for _, t := range q.pending {
			if (self == nil || t.seq < self.seq) && t.uploaded && !t.active && t.owner == o && t.body == body {
				match = true
				break
			}
		}
		changed := q.changed
		q.mu.Unlock()
		if !match || time.Until(end) <= 0 {
			return nil
		}
		timer := time.NewTimer(time.Until(end))
		select {
		case <-changed:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-q.failed:
			timer.Stop()
			return nil
		}
		timer.Stop()
	}
}
