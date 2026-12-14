package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"
)

// Read to EOF to detect disconnects while waiting. Never spool prompts to disk.
func bufferBody(w http.ResponseWriter, r *http.Request, l limits) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	src := http.MaxBytesReader(w, r.Body, l.maxBody)
	defer src.Close()
	data, err := io.ReadAll(src)
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	return data, nil
}

type watchedWriter struct {
	http.ResponseWriter
	idle     time.Duration
	deadline time.Time
}

func (w watchedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w watchedWriter) Write(b []byte) (int, error) {
	d := time.Now().Add(w.idle)
	if d.After(w.deadline) {
		d = w.deadline
	}
	http.NewResponseController(w.ResponseWriter).SetWriteDeadline(d)
	return w.ResponseWriter.Write(b)
}

type idleBody struct {
	io.ReadCloser
	idle   time.Duration
	cancel context.CancelFunc
}

func (b idleBody) Read(p []byte) (int, error) {
	timer := time.AfterFunc(b.idle, b.cancel)
	defer timer.Stop()
	return b.ReadCloser.Read(p)
}

type clientKey struct{}

// Keep the upstream request alive only for ordinary, synchronous JSON POSTs.
func shouldDrain(r *http.Request, data []byte) bool {
	if r.Method != http.MethodPost || len(data) == 0 {
		return false
	}
	var opts struct{ Stream bool }
	return json.Unmarshal(data, &opts) == nil && !opts.Stream
}

type drainingWriter struct {
	watchedWriter
	client  context.Context
	discard bool
}

func (w *drainingWriter) Write(b []byte) (int, error) {
	if !w.discard && w.client.Err() == nil {
		n, err := w.watchedWriter.Write(b)
		if err == nil && n == len(b) {
			return n, nil
		}
		w.discard = true
	}
	// Continue consuming the response under the original active and idle limits.
	return len(b), nil
}

func forwarder(u *url.URL, tr http.RoundTripper, idle time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		deadline, _ := r.Context().Deadline()
		http.NewResponseController(w).SetWriteDeadline(deadline)
		writer := watchedWriter{w, idle, deadline}
		var out http.ResponseWriter = writer
		client, _ := r.Context().Value(clientKey{}).(context.Context)
		if client != nil {
			out = &drainingWriter{watchedWriter: writer, client: client}
		}
		var stop func() bool
		defer func() {
			if stop != nil {
				stop()
			}
		}()
		proxy := &httputil.ReverseProxy{Transport: tr, Rewrite: func(p *httputil.ProxyRequest) { p.SetURL(u) }, FlushInterval: -1,
			ModifyResponse: func(res *http.Response) error {
				if kind, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type")); client != nil && kind == "text/event-stream" {
					stop = context.AfterFunc(client, cancel)
				}
				res.Body = idleBody{res.Body, idle, cancel}
				return nil
			}}
		proxy.ServeHTTP(out, r.WithContext(ctx))
	})
}
