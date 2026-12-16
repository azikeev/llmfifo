package main

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

type queueStats struct {
	admissions, overflows, restores, timeouts, started, finished, waitNS, activeNS atomic.Uint64
}

func (a *application) metrics(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	if r.Method != "GET" {
		w.WriteHeader(405)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	gauge := func(name string, v any) { fmt.Fprintf(w, "# TYPE fifo_%s gauge\nfifo_%s %v\n", name, name, v) }
	var names []string
	samples := map[string]string{}
	for _, item := range []struct {
		name string
		q    *queue
	}{{"normal", a.q}, {"priority", a.high}} {
		q := item.q
		q.mu.Lock()
		active := 0
		var oldest time.Time
		for _, t := range q.pending {
			if t.active {
				active++
				continue
			}
			if oldest.IsZero() || t.start.Before(oldest) {
				oldest = t.start
			}
		}
		waiting, reserved, outstanding := len(q.pending)-active, len(q.reserved), len(q.outstanding)
		q.mu.Unlock()
		var age float64
		if !oldest.IsZero() {
			age = time.Since(oldest).Seconds()
		}
		emit := func(name, kind string, v any) {
			if !q.priority {
				names = append(names, name)
				samples[name] = fmt.Sprintf("# TYPE fifo_%s %s\n", name, kind)
			}
			samples[name] += fmt.Sprintf("fifo_%s{queue=%q} %v\n", name, item.name, v)
		}
		emit("waiting", "gauge", waiting)
		emit("active", "gauge", active)
		emit("reserved", "gauge", reserved)
		emit("capacity", "gauge", q.limit)
		emit("outstanding", "gauge", outstanding)
		emit("oldest_wait_seconds", "gauge", age)
		emit("admissions_total", "counter", q.stats.admissions.Load())
		emit("overflows_total", "counter", q.stats.overflows.Load())
		emit("restores_total", "counter", q.stats.restores.Load())
		emit("timeouts_total", "counter", q.stats.timeouts.Load())
		emit("started_total", "counter", q.stats.started.Load())
		emit("finished_total", "counter", q.stats.finished.Load())
		emit("wait_seconds_total", "counter", float64(q.stats.waitNS.Load())/1e9)
		emit("processing_seconds_total", "counter", float64(q.stats.activeNS.Load())/1e9)
	}
	for _, name := range names {
		fmt.Fprint(w, samples[name])
	}
	enabled := 0
	if c := a.q.cache; c != nil {
		enabled = 1
		fmt.Fprintf(w, "# TYPE fifo_invalid_key_rejections_total counter\nfifo_invalid_key_rejections_total %d\n# TYPE fifo_invalid_key_stores_total counter\nfifo_invalid_key_stores_total %d\n# TYPE fifo_garnet_errors_total counter\nfifo_garnet_errors_total %d\n", c.hits.Load(), c.stores.Load(), c.failures.Load())
	}
	gauge("invalid_key_cache_enabled", enabled)
}
