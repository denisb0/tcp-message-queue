package broker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

type Message string
type Event string

const (
	SubscriberConnected    Event = "subscriber_connected"
	SubscriberDisconnected Event = "subscriber_disconnected"
	NoSubscribersAvailable Event = "no_subscribers_available"
	pollingInterval              = 50 * time.Millisecond
)

type MessageBuffer interface {
	Push(Message) error
	PopAll() []Message
}

type Broker struct {
	publishers     map[string]chan<- Event
	subscribers    map[string]chan<- Message
	chanBufferSize int
	buffer         MessageBuffer
	mu             sync.RWMutex
}

func NewBroker(buffer MessageBuffer, chanBufferSize int) *Broker {
	return &Broker{
		publishers:     make(map[string]chan<- Event),
		subscribers:    make(map[string]chan<- Message),
		chanBufferSize: chanBufferSize,
		buffer:         buffer,
	}
}

func (br *Broker) RegisterPublisher(id string) (<-chan Event, error) {
	br.mu.Lock()
	defer br.mu.Unlock()

	if _, ok := br.publishers[id]; ok {
		return nil, fmt.Errorf("publisher %s already registered", id)
	}

	ch := make(chan Event, br.chanBufferSize)
	br.publishers[id] = ch
	return ch, nil
}

func (br *Broker) UnregisterPublisher(id string) error {
	br.mu.Lock()
	defer br.mu.Unlock()

	pubCh, ok := br.publishers[id]
	if ok {
		close(pubCh)
		delete(br.publishers, id)
	}
	return nil
}

func (br *Broker) RegisterSubscriber(id string) (<-chan Message, error) {
	br.mu.Lock()

	if _, ok := br.subscribers[id]; ok {
		return nil, fmt.Errorf("subscriber %s already registered", id)
	}

	ch := make(chan Message, br.chanBufferSize)
	br.subscribers[id] = ch

	br.mu.Unlock()

	br.sendEvent(SubscriberConnected)
	return ch, nil
}

func (br *Broker) UnregisterSubscriber(id string) error {
	br.mu.Lock()

	subCh, ok := br.subscribers[id]
	if ok {
		close(subCh)
		delete(br.subscribers, id)
	}

	br.mu.Unlock()

	if !ok {
		return nil
	}

	br.sendEvent(SubscriberDisconnected)
	if len(br.subscribers) == 0 {
		br.sendEvent(NoSubscribersAvailable)
	}
	return nil
}

func (br *Broker) PublishMessage(msg Message) error {
	return br.buffer.Push(msg)
}

func (br *Broker) sendEvent(event Event) {
	if err := br.notifyPublishers(event); err != nil {
		slog.Error(err.Error())
	}
}

func (br *Broker) notifyPublishers(event Event) error {
	br.mu.RLock()
	defer br.mu.RUnlock()

	var failed []string

	// non-blocking publish for simplicity
	for id, ch := range br.publishers {
		select {
		case ch <- event:
		default:
			failed = append(failed, id)
		}
	}

	if len(failed) > 0 {
		return fmt.Errorf("failed to notify publishers: %v", failed)
	}
	return nil
}

func (br *Broker) Run(ctx context.Context) {
	ticker := time.NewTicker(pollingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			br.shutdown()
			return

		case <-ticker.C:
			messages := br.buffer.PopAll()
			if len(messages) == 0 {
				continue
			}

			br.distributeMessages(messages)
		}
	}
}

func (br *Broker) distributeMessages(messages []Message) {
	br.mu.RLock()
	defer br.mu.RUnlock()

	// non-blocking publish for simplicity
	for _, msg := range messages {
		for id, ch := range br.subscribers {
			select {
			case ch <- msg:
			default:
				slog.Warn("dropped message for subscriber", "id", id)
			}
		}
	}
}

func (br *Broker) shutdown() {
	slog.Info("starting graceful shutdown")

	messages := br.buffer.PopAll()
	if len(messages) > 0 {
		br.distributeMessages(messages)
	}

	br.mu.Lock()
	defer br.mu.Unlock()

	for _, ch := range br.subscribers {
		close(ch)
	}
	br.subscribers = nil
	slog.Info("closed subscriber channels")

	for _, ch := range br.publishers {
		close(ch)
	}
	br.publishers = nil
	slog.Info("closed publisher channels")

	slog.Info("shutdown complete")
}
