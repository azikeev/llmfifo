package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCacheRules(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c := &negativeCache{cacheConfig: cacheConfig{Address: ln.Addr().String(), Prefix: "test:"}, timeout: time.Second}
	r := httptest.NewRequest("POST", "/", nil)
	r.Header.Set("Authorization", "Bearer secret-test")
	digest := keyDigest(r)
	if len(digest) != 64 {
		t.Fatal("digest")
	}
	for _, msg := range []string{`{"error":{"type":"provider_error","param":"key"}}`, `{"error":{"type":"token_not_found_in_db","param":"model"}}`, strings.Repeat("x", 8193)} {
		b := &authBody{ReadCloser: io.NopCloser(strings.NewReader(msg)), digest: digest, cache: c}
		io.Copy(io.Discard, b)
	}
	if c.failures.Load() != 0 || c.stores.Load() != 0 {
		t.Fatal("cached unrelated error")
	}
	done := make(chan bool, 1)
	go func() {
		for _, cmd := range []string{"SET", "EXISTS"} {
			conn, e := ln.Accept()
			if e != nil {
				done <- false
				return
			}
			reader := bufio.NewReader(conn)
			var count int
			fmt.Fscanf(reader, "*%d\r\n", &count)
			fields := []string{}
			for i := 0; i < count; i++ {
				reader.ReadString('\n')
				v, _ := reader.ReadString('\n')
				fields = append(fields, strings.TrimSpace(v))
			}
			if len(fields) < 2 || fields[0] != cmd || fields[1] != "test:"+digest {
				conn.Close()
				done <- false
				return
			}
			if cmd == "SET" {
				io.WriteString(conn, "+OK\r\n")
			} else {
				io.WriteString(conn, ":1\r\n")
			}
			conn.Close()
		}
		done <- true
	}()
	b := &authBody{ReadCloser: io.NopCloser(strings.NewReader(`{"error":{"type":"token_not_found_in_db","param":"key"}}`)), digest: digest, cache: c}
	io.Copy(io.Discard, b)
	w := httptest.NewRecorder()
	if !c.reject(w, r) || w.Code != 401 || c.stores.Load() != 1 || !<-done {
		t.Fatal("cache failed")
	}
	ln.Close()
	if c.reject(w, r) || c.failures.Load() != 1 {
		t.Fatal("cache outage")
	}
}
func TestMetricsSnapshot(t *testing.T) {
	a := application{q: newQueue(3, limits{}, brokerConfig{}), high: newQueue(2, limits{}, brokerConfig{})}
	a.high.priority = true
	ticket, _ := a.q.register(time.Now())
	defer a.q.finish(ticket, false)
	w := httptest.NewRecorder()
	a.metrics(w, httptest.NewRequest(http.MethodGet, "/metrics", nil).WithContext(context.Background()))
	for _, sample := range []string{`fifo_waiting{queue="normal"} 1`, `fifo_waiting{queue="priority"} 0`, "fifo_invalid_key_cache_enabled 0"} {
		if !strings.Contains(w.Body.String(), sample) {
			t.Fatal(sample)
		}
	}
}
