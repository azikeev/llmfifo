package main

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Bound every socket write, including acknowledgements and heartbeats.
type brokerSocket struct {
	net.Conn
	timeout time.Duration
}

func (c brokerSocket) Write(data []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(data)
}

type brokerConfig struct {
	PriorityQueue  string `json:"priority_queue"`
	ConfirmTimeout string `json:"confirm_timeout"`
	timeout        time.Duration
	Address        string `json:"address"`
	Vhost          string `json:"vhost"`
	Username       string `json:"username"`
	PasswordFile   string `json:"password_file"`
	Queue          string `json:"queue"`
}

func (q *queue) connect(testOnly bool) (*amqp.Connection, error) {
	b := q.broker
	if testOnly && !strings.HasSuffix(b.Queue, ".test") {
		return nil, errors.New("integration queue must end in .test")
	}
	data, err := os.ReadFile(b.PasswordFile)
	if err != nil {
		return nil, err
	}
	password := strings.TrimRight(string(data), "\r\n")
	if password == "" || strings.ContainsAny(password, "\r\n") || strings.HasPrefix(password, "\uFEFF") {
		return nil, errors.New("invalid RabbitMQ password file")
	}
	u := url.URL{Scheme: "amqp", Host: b.Address}
	var socket net.Conn
	dial := func(network, address string) (net.Conn, error) {
		var err error
		socket, err = amqp.DefaultDial(b.timeout)(network, address)
		if err != nil {
			return nil, err
		}
		return brokerSocket{socket, b.timeout}, nil
	}
	conn, err := amqp.DialConfig(u.String(), amqp.Config{Dial: dial, Vhost: b.Vhost, SASL: []amqp.Authentication{&amqp.PlainAuth{Username: b.Username, Password: password}}})
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			conn.CloseDeadline(time.Now().Add(time.Second))
		}
	}()
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	state, err := ch.QueueDeclare(b.Queue, true, false, false, false, amqp.Table{"x-queue-type": "classic"})
	if err != nil {
		return nil, err
	}
	if testOnly && (state.Messages != 0 || state.Consumers != 0) {
		return nil, errors.New("test queue is occupied")
	}
	if err = ch.Qos(1, 0, false); err != nil {
		return nil, err
	}
	deliveries, err := ch.Consume(b.Queue, "", false, true, false, false, nil)
	if err != nil {
		return nil, err
	}
	pub, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err = pub.Confirm(false); err != nil {
		return nil, err
	}
	confirms := pub.NotifyPublish(make(chan amqp.Confirmation, 1))
	returns := pub.NotifyReturn(make(chan amqp.Return, 1))
	send := func(id string) error {
		if err := pub.Publish("", b.Queue, true, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte(id)}); err != nil {
			return err
		}
		select {
		case c, open := <-confirms:
			if open && c.Ack {
				select {
				case <-returns:
					return errors.New("unroutable")
				default:
					return nil
				}
			}
		case <-q.failed:
		}
		return errors.New("publish unconfirmed")
	}
	for name, channel := range map[string]*amqp.Channel{"publisher": pub, "consumer": ch} {
		closed := channel.NotifyClose(make(chan *amqp.Error, 1))
		go func() {
			e, open := <-closed
			if open {
				q.fail(fmt.Errorf("%s channel: %v", name, e))
			} else {
				q.fail(fmt.Errorf("%s channel closed", name))
			}
		}()
	}
	cancelled := ch.NotifyCancel(make(chan string, 1))
	go func() {
		select {
		case <-q.failed:
		case tag, open := <-cancelled:
			if open {
				q.fail(fmt.Errorf("consumer cancelled: %s", tag))
			}
		}
	}()
	go q.publisher(send, func() { socket.Close() })
	go func() {
		for d := range deliveries {
			id := string(d.Body)
			q.deliver(id)
			if err := d.Ack(false); err != nil {
				q.fail(fmt.Errorf("ack: %w", err))
				return
			}
			q.release(id)
		}
		q.fail(errors.New("delivery stream ended"))
	}()
	ok = true
	return conn, nil
}
