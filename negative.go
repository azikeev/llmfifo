package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

type cacheConfig struct {
	Address      string `json:"address"`
	Prefix       string `json:"prefix"`
	Timeout      string `json:"timeout"`
	PasswordFile string `json:"password_file"`
	Username     string `json:"username"`
}
type negativeCache struct {
	cacheConfig
	timeout                time.Duration
	password               string
	hits, stores, failures atomic.Uint64
}

func (c cacheConfig) open(dir string) (*negativeCache, error) {
	if c == (cacheConfig{}) {
		return nil, nil
	}
	h, p, e := net.SplitHostPort(c.Address)
	d, err := time.ParseDuration(c.Timeout)
	if e != nil || !local(h) || !validPort(p) || err != nil || d <= 0 || strings.TrimSpace(c.Prefix) == "" {
		return nil, errors.New("invalid invalid_key_cache configuration")
	}
	n := &negativeCache{cacheConfig: c, timeout: d}
	if c.PasswordFile != "" {
		file := c.PasswordFile
		if !filepath.IsAbs(file) {
			file = filepath.Join(dir, file)
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		n.password = strings.TrimRight(string(raw), "\r\n")
		if n.password == "" || strings.ContainsAny(n.password, "\r\n") {
			return nil, errors.New("invalid Garnet password file")
		}
	} else if c.Username != "" {
		return nil, errors.New("missing Garnet password file")
	}
	return n, nil
}

func keyDigest(r *http.Request) string {
	if len(r.Header.Values("Authorization")) != 1 || r.Header.Get("X-Api-Key") != "" || r.Header.Get("Cookie") != "" {
		return ""
	}
	tok := strings.Fields(r.Header.Get("Authorization"))
	if len(tok) != 2 || !strings.EqualFold(tok[0], "Bearer") {
		return ""
	}
	hash := sha256.Sum256([]byte(tok[1]))
	return hex.EncodeToString(hash[:])
}

// One bounded RESP2 exchange. Never log the connection payload or server errors.
func (n *negativeCache) command(ctx context.Context, args ...string) (reply string) {
	defer func() {
		if reply == "" {
			n.failures.Add(1)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", n.Address)
	if err != nil {
		return ""
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if conn.SetDeadline(deadline) != nil {
		return ""
	}
	var b bytes.Buffer
	write := func(parts ...string) {
		fmt.Fprintf(&b, "*%d\r\n", len(parts))
		for _, part := range parts {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(part), part)
		}
	}
	if n.password != "" {
		if n.Username != "" {
			write("AUTH", n.Username, n.password)
		} else {
			write("AUTH", n.password)
		}
	}
	write(args...)
	if _, err = b.WriteTo(conn); err != nil {
		return ""
	}
	reader := bufio.NewReader(conn)
	read := func() string {
		line, e := reader.ReadSlice('\n')
		if e != nil {
			return ""
		}
		return string(line)
	}
	if n.password != "" && read() != "+OK\r\n" {
		return ""
	}
	switch line := read(); line {
	case ":0\r\n", ":1\r\n", "+OK\r\n":
		return line
	}
	return ""
}

func (n *negativeCache) reject(w http.ResponseWriter, r *http.Request) bool {
	if n == nil {
		return false
	}
	digest := keyDigest(r)
	if digest == "" || n.command(r.Context(), "EXISTS", n.Prefix+digest) != ":1\r\n" {
		return false
	}
	n.hits.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("WWW-Authenticate", "Bearer")
	w.WriteHeader(401)
	io.WriteString(w, `{"error":{"message":"Invalid API key","type":"token_not_found_in_db","param":"key","code":"401"}}`)
	return true
}

type checkingTransport struct {
	http.RoundTripper
	cache *negativeCache
}

func (t checkingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	// Keep the small authentication error readable even for gzip-capable clients.
	r = r.Clone(r.Context())
	r.Header.Set("Accept-Encoding", "identity")
	res, err := t.RoundTripper.RoundTrip(r)
	if err == nil && res.StatusCode == 401 {
		if digest := keyDigest(r); digest != "" {
			res.Body = &authBody{ReadCloser: res.Body, cache: t.cache, digest: digest}
		}
	}
	return res, err
}

type authBody struct {
	io.ReadCloser
	cache  *negativeCache
	digest string
	data   []byte
	done   bool
}

func (b *authBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if !b.done {
		if len(b.data)+n > 8192 {
			b.done = true
			return n, err
		}
		b.data = append(b.data, p[:n]...)
		if err == io.EOF {
			b.done = true
			var response struct{ Error struct{ Type, Param string } }
			if json.Unmarshal(b.data, &response) == nil && response.Error.Type == "token_not_found_in_db" && response.Error.Param == "key" {
				if b.cache.command(context.Background(), "SET", b.cache.Prefix+b.digest, "1") == "+OK\r\n" {
					b.cache.stores.Add(1)
				}
			}
		}
	}
	return n, err
}
