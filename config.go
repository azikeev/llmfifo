package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type config struct {
	Cache       cacheConfig  `json:"invalid_key_cache"`
	Metrics     string       `json:"metrics_listen"`
	PeerCheck   string       `json:"windows_peer_check_interval"`
	RetryGrace  string       `json:"retry_grace"`
	Retry       string       `json:"reservation_timeout"`
	TrustRealIP bool         `json:"trust_nginx_real_ip"`
	Broker      brokerConfig `json:"rabbitmq"`
	Listeners   struct {
		Normal   string `json:"normal"`
		Priority string `json:"priority"`
	} `json:"listeners"`
	PriorityCapacity int    `json:"priority_capacity"`
	Upstream         string `json:"upstream"`
	Capacity         int    `json:"capacity"`
	MaxBody          int64  `json:"max_body_bytes"`
	Header           string `json:"read_header_timeout"`
	Upload           string `json:"upload_timeout"`
	Wait             string `json:"queue_wait_timeout"`
	Connect          string `json:"upstream_connect_timeout"`
	Response         string `json:"upstream_response_header_timeout"`
	Idle             string `json:"stream_idle_timeout"`
	Active           string `json:"max_request_duration"`
	Shutdown         string `json:"shutdown_timeout"`
}

type limits struct {
	retry, grace, peerCheck                                         time.Duration
	trustRealIP                                                     bool
	header, upload, wait, connect, response, idle, active, shutdown time.Duration
	maxBody                                                         int64
}

func validPort(s string) bool { n, e := strconv.ParseUint(s, 10, 16); return e == nil && n > 0 }

func local(host string) bool {
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

func (c *config) Validate() (limits, *url.URL, error) {
	l := limits{maxBody: c.MaxBody}
	l.trustRealIP = c.TrustRealIP
	if c.PeerCheck != "" {
		d, err := time.ParseDuration(c.PeerCheck)
		if err != nil || (d != 0 && d < 50*time.Millisecond) {
			return l, nil, fmt.Errorf("invalid windows_peer_check_interval")
		}
		l.peerCheck = d
	}
	if c.RetryGrace != "" {
		d, err := time.ParseDuration(c.RetryGrace)
		if err != nil || d < 0 {
			return l, nil, fmt.Errorf("invalid retry_grace")
		}
		l.grace = d
	}
	if c.Retry != "" {
		d, err := time.ParseDuration(c.Retry)
		if err != nil || d < 0 {
			return l, nil, fmt.Errorf("invalid reservation_timeout")
		}
		l.retry = d
	}
	host, p, err := net.SplitHostPort(c.Listeners.Normal)
	if err != nil || !local(host) || !validPort(p) {
		return l, nil, fmt.Errorf("listen requires loopback host:port")
	}
	ph, pp, err := net.SplitHostPort(c.Listeners.Priority)
	if err != nil || !local(ph) || !validPort(pp) {
		return l, nil, fmt.Errorf("priority requires loopback host:port")
	}
	if c.PriorityCapacity < 1 || c.PriorityCapacity > 1000000 || c.Broker.PriorityQueue == "" || c.Broker.Queue == c.Broker.PriorityQueue {
		return l, nil, fmt.Errorf("invalid priority capacity or duplicate queue")
	}
	u, err := url.Parse(c.Upstream)
	if err != nil || !local(u.Hostname()) || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || (u.EscapedPath() != "" && u.EscapedPath() != "/") || strings.ContainsAny(c.Upstream, "?#") || strings.HasSuffix(u.Host, ":") || (u.Port() != "" && !validPort(u.Port())) {
		return l, nil, fmt.Errorf("upstream requires a local HTTP(S) origin")
	}
	b := &c.Broker
	bh, bp, err := net.SplitHostPort(b.Address)
	if err != nil || !local(bh) || !validPort(bp) || b.Vhost == "" || b.Username == "" || b.Queue == "" || b.PasswordFile == "" {
		return l, nil, fmt.Errorf("invalid local rabbitmq configuration")
	}
	up := u.Port()
	if up == "" {
		up = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	listenPort, _ := strconv.Atoi(p)
	targetPort, _ := strconv.Atoi(up)
	amqpPort, _ := strconv.Atoi(bp)
	priorityPort, _ := strconv.Atoi(pp)
	if priorityPort == listenPort || priorityPort == targetPort || priorityPort == amqpPort || listenPort == targetPort || listenPort == amqpPort || targetPort == amqpPort {
		return l, nil, fmt.Errorf("local service ports must differ")
	}
	if c.Capacity < 1 || c.Capacity > 1000000 || l.maxBody < 1 || l.maxBody >= 1<<62 {
		return l, nil, fmt.Errorf("invalid capacity or body limits")
	}
	for _, v := range []struct {
		name, value string
		dst         *time.Duration
	}{
		{"read_header_timeout", c.Header, &l.header},
		{"upload_timeout", c.Upload, &l.upload},
		{"queue_wait_timeout", c.Wait, &l.wait},
		{"upstream_connect_timeout", c.Connect, &l.connect},
		{"upstream_response_header_timeout", c.Response, &l.response},
		{"stream_idle_timeout", c.Idle, &l.idle},
		{"max_request_duration", c.Active, &l.active},
		{"shutdown_timeout", c.Shutdown, &l.shutdown},
		{"rabbitmq.confirm_timeout", b.ConfirmTimeout, &b.timeout},
	} {
		*v.dst, err = time.ParseDuration(v.value)
		if err != nil || *v.dst <= 0 {
			return l, nil, fmt.Errorf("%s requires a positive duration", v.name)
		}
	}
	return l, u, nil
}

type application struct {
	monitor        *http.Server
	server         *http.Server
	priorityServer *http.Server
	high           *queue
	q              *queue
}

func loadServer(path string) (*application, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	var c config
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, fmt.Errorf("expected exactly one JSON object")
	}
	l, u, err := c.Validate()
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(c.Broker.PasswordFile) {
		c.Broker.PasswordFile = filepath.Join(filepath.Dir(path), c.Broker.PasswordFile)
	}
	q := newQueue(c.Capacity, l, c.Broker)
	tr := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: l.connect}).DialContext,
		TLSHandshakeTimeout:   l.connect,
		ResponseHeaderTimeout: l.response,
		IdleConnTimeout:       l.idle,
		DisableCompression:    true,
	}
	q.cache, err = c.Cache.open(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	var normal http.RoundTripper = tr
	if q.cache != nil {
		normal = checkingTransport{tr, q.cache}
	}
	q.next = forwarder(u, normal, l.idle)
	highLimits := l
	highLimits.retry = 0
	highLimits.trustRealIP = false
	highBroker := c.Broker
	highBroker.Queue = highBroker.PriorityQueue
	high := newQueue(c.PriorityCapacity, highLimits, highBroker)
	high.scheduler = q.scheduler
	high.priority = true
	high.next = forwarder(u, tr, l.idle)
	server := func(addr string, h http.Handler) *http.Server {
		return &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: min(l.header, l.upload, l.wait), ReadTimeout: min(l.upload, l.wait)}
	}
	app := &application{server: server(c.Listeners.Normal, q), q: q, priorityServer: server(c.Listeners.Priority, high), high: high}
	if c.Metrics != "" {
		h, p, e := net.SplitHostPort(c.Metrics)
		if e != nil || !local(h) || !validPort(p) {
			return nil, fmt.Errorf("metrics_listen requires loopback host:port")
		}
		app.monitor = &http.Server{Addr: c.Metrics, Handler: http.HandlerFunc(app.metrics), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	}
	return app, nil
}
