package testutil

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type TestPublisher struct {
	conn      net.Conn
	mu        sync.Mutex
	connected bool
}

func ConnectPublisher(t *testing.T, port int) *TestPublisher {
	t.Helper()

	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 2*time.Second)
	require.NoError(t, err, "failed to connect publisher")

	return &TestPublisher{
		conn:      conn,
		connected: true,
	}
}

func (p *TestPublisher) SendMessage(t *testing.T, msg string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()

	require.True(t, p.connected, "publisher not connected")

	_, err := p.conn.Write([]byte(msg + "\n"))
	require.NoError(t, err, "failed to send message")
}

func (p *TestPublisher) SendMessages(t *testing.T, messages ...string) {
	t.Helper()
	for _, msg := range messages {
		p.SendMessage(t, msg)
	}
}

func (p *TestPublisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.connected {
		return nil
	}

	p.connected = false
	return p.conn.Close()
}

type TestSubscriber struct {
	conn      net.Conn
	reader    *bufio.Reader
	messages  chan string
	errors    chan error
	done      chan struct{}
	mu        sync.Mutex
	connected bool
}

func ConnectSubscriber(t *testing.T, port int) *TestSubscriber {
	t.Helper()

	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 2*time.Second)
	require.NoError(t, err, "failed to connect subscriber")

	sub := &TestSubscriber{
		conn:      conn,
		reader:    bufio.NewReader(conn),
		messages:  make(chan string, 100),
		errors:    make(chan error, 1),
		done:      make(chan struct{}),
		connected: true,
	}

	go sub.readLoop()

	return sub
}

func (s *TestSubscriber) readLoop() {
	defer close(s.done)

	for {
		line, err := s.reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				return
			}
			select {
			case s.errors <- err:
				// return error
			default:
			}
			return
		}

		msg := strings.TrimSpace(line)
		if msg != "" {
			s.messages <- msg
		}
	}
}

func (s *TestSubscriber) ReceiveMessage(t *testing.T, timeout time.Duration) (string, bool, error) {
	t.Helper()

	select {
	case msg := <-s.messages:
		return msg, true, nil
	case err := <-s.errors:
		return "", false, err
	case <-time.After(timeout):
		return "", false, nil
	}
}

func (s *TestSubscriber) ReceiveMessages(t *testing.T, count int, timeout time.Duration) []string {
	t.Helper()

	messages := make([]string, 0, count)
	deadline := time.Now().Add(timeout)

	for i := 0; i < count; i++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timeout waiting for message %d/%d", i+1, count)
		}

		msg, ok, _ := s.ReceiveMessage(t, remaining)
		require.True(t, ok, "failed to receive message %d/%d", i+1, count)
		messages = append(messages, msg)
	}

	return messages
}

func (s *TestSubscriber) AssertNoMoreMessages(t *testing.T, duration time.Duration) {
	t.Helper()

	select {
	case msg := <-s.messages:
		t.Fatalf("unexpected message received: %s", msg)
	case <-time.After(duration):
		// no messages
	}
}

func (s *TestSubscriber) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.connected {
		return nil
	}

	s.connected = false
	err := s.conn.Close()
	<-s.done // wait for read loop to finish
	return err
}
