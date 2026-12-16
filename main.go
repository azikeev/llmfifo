package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func (a *application) shutdown() error {
	if a.high == nil {
		return a.drain()
	}
	other := application{server: a.priorityServer, q: a.high}
	result := make(chan error, 1)
	go func() { result <- other.drain() }()
	return errors.Join(a.drain(), <-result)
}

func (a *application) drain() error {
	a.q.drainReservations()
	ctx, cancel := context.WithTimeout(context.Background(), a.q.limits.shutdown)
	defer cancel()
	if err := a.server.Shutdown(ctx); err != nil {
		a.server.Close()
		return err
	}
	// Allow the consumer to acknowledge the final delivery before closing AMQP.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		a.q.mu.Lock()
		n := len(a.q.outstanding)
		a.q.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-a.q.failed:
			return errors.New("broker unavailable during drain")
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (a *application) run(ctx context.Context) error {
	normal, err := net.Listen("tcp", a.server.Addr)
	if err != nil {
		return err
	}
	defer normal.Close()
	priority, err := net.Listen("tcp", a.priorityServer.Addr)
	if err != nil {
		return err
	}
	defer priority.Close()
	for _, q := range []*queue{a.q, a.high} {
		conn, err := q.connect(false)
		if err != nil {
			return err
		}
		defer func() { q.stop(); conn.CloseDeadline(time.Now().Add(time.Second)) }()
	}
	stopped := make(chan error, 3)
	if a.monitor != nil {
		listener, e := net.Listen("tcp", a.monitor.Addr)
		if e != nil {
			return e
		}
		defer a.monitor.Close()
		go func() { stopped <- a.monitor.Serve(listener) }()
	}
	go func() { stopped <- a.server.Serve(normal) }()
	go func() { stopped <- a.priorityServer.Serve(priority) }()
	slog.Info("gateway started", "normal", normal.Addr(), "priority", priority.Addr())
	var cause error
	select {
	case cause = <-stopped:
	case <-ctx.Done():
	case <-a.q.failed:
		cause = errors.New("normal broker failure")
	case <-a.high.failed:
		cause = errors.New("priority broker failure")
	}
	if cause != nil {
		a.q.stop()
		a.high.stop()
	}
	return errors.Join(cause, a.shutdown())
}

func main() {
	path := flag.String("config", "", "path to required JSON configuration")
	flag.Parse()
	if *path == "" || flag.NArg() != 0 {
		log.Fatal("usage: fifo -config <path-to-config.json>")
	}
	app, err := loadServer(*path)
	if err != nil {
		log.Fatalf("config %q: %v", *path, err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err = app.run(ctx); err != nil {
		log.Fatal(err)
	}
}
