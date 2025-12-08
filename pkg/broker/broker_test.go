package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/buffer"
	"github.com/stretchr/testify/assert"
)

const (
	testTimeout     = 2 * time.Second
	eventTimeout    = 200 * time.Millisecond
	bufferSize      = 10
	chanBufferSize  = 10
	pollingWaitTime = 100 * time.Millisecond // Wait time for broker polling cycle
)

func setupBroker(t *testing.T) (*broker.Broker, context.Context, context.CancelFunc) {
	buf := buffer.NewBuffer(bufferSize)
	br := broker.NewBroker(buf, chanBufferSize)
	ctx, cancel := context.WithCancel(context.Background())

	// Start broker in background
	go br.Run(ctx)

	t.Cleanup(func() {
		cancel()
	})

	return br, ctx, cancel
}

// receiveEvent waits for an event with timeout
func receiveEvent(t *testing.T, ch <-chan broker.Event, timeout time.Duration) (broker.Event, bool) {
	t.Helper()
	select {
	case event := <-ch:
		return event, true
	case <-time.After(timeout):
		return "", false
	}
}

// receiveMessage waits for a message with timeout
func receiveMessage(t *testing.T, ch <-chan broker.Message, timeout time.Duration) (broker.Message, bool) {
	t.Helper()
	select {
	case msg := <-ch:
		return msg, true
	case <-time.After(timeout):
		return "", false
	}
}

func TestBroker_RegisterUnregisterPublisher(t *testing.T) {
	br, _, cancel := setupBroker(t)
	defer cancel()

	eventCh, err := br.RegisterPublisher("pub1")
	assert.NoError(t, err)
	assert.NotNil(t, eventCh)

	// Attempt to register duplicate publisher
	_, err = br.RegisterPublisher("pub1")
	assert.ErrorContains(t, err, "already registered")

	err = br.UnregisterPublisher("pub1")
	assert.NoError(t, err)
}

func TestBroker_SubscriberEvents(t *testing.T) {
	br, _, cancel := setupBroker(t)
	defer cancel()

	// Register publisher to receive events
	eventCh, err := br.RegisterPublisher("pub1")
	assert.NoError(t, err)

	// Register subscriber - should trigger SubscriberConnected event
	_, err = br.RegisterSubscriber("sub1")
	assert.NoError(t, err)

	// Verify event received
	event, ok := receiveEvent(t, eventCh, eventTimeout)
	assert.True(t, ok, "should receive SubscriberConnected event")
	assert.Equal(t, broker.SubscriberConnected, event)

	// Unregister subscriber - should trigger SubscriberDisconnected event
	err = br.UnregisterSubscriber("sub1")
	assert.NoError(t, err)

	// Verify SubscriberDisconnected event
	event, ok = receiveEvent(t, eventCh, eventTimeout)
	assert.True(t, ok, "should receive SubscriberDisconnected event")
	assert.Equal(t, broker.SubscriberDisconnected, event)

	// Verify NoSubscribersAvailable event
	event, ok = receiveEvent(t, eventCh, eventTimeout)
	assert.True(t, ok, "should receive NoSubscribersAvailable event")
	assert.Equal(t, broker.NoSubscribersAvailable, event)
}

func TestBroker_MessageDistributionToMultipleSubscribers(t *testing.T) {
	br, _, cancel := setupBroker(t)
	defer cancel()

	// Register multiple subscribers and publish
	msgCh1, err := br.RegisterSubscriber("sub1")
	assert.NoError(t, err)

	msgCh2, err := br.RegisterSubscriber("sub2")
	assert.NoError(t, err)

	msgCh3, err := br.RegisterSubscriber("sub3")
	assert.NoError(t, err)

	testMsg := broker.Message("broadcast message")
	err = br.PublishMessage(testMsg)
	assert.NoError(t, err)

	// Wait for broker polling cycle
	time.Sleep(pollingWaitTime)

	// Verify all subscribers receive the message
	msg1, ok1 := receiveMessage(t, msgCh1, eventTimeout)
	assert.True(t, ok1, "subscriber 1 should receive message")
	assert.Equal(t, testMsg, msg1)

	msg2, ok2 := receiveMessage(t, msgCh2, eventTimeout)
	assert.True(t, ok2, "subscriber 2 should receive message")
	assert.Equal(t, testMsg, msg2)

	msg3, ok3 := receiveMessage(t, msgCh3, eventTimeout)
	assert.True(t, ok3, "subscriber 3 should receive message")
	assert.Equal(t, testMsg, msg3)
}

func TestBroker_MultipleMessages(t *testing.T) {
	br, _, cancel := setupBroker(t)
	defer cancel()

	// Register subscriber
	msgCh, err := br.RegisterSubscriber("sub1")
	assert.NoError(t, err)

	// Publish multiple messages
	msg1 := broker.Message("message 1")
	msg2 := broker.Message("message 2")
	msg3 := broker.Message("message 3")

	err = br.PublishMessage(msg1)
	assert.NoError(t, err)
	err = br.PublishMessage(msg2)
	assert.NoError(t, err)
	err = br.PublishMessage(msg3)
	assert.NoError(t, err)

	// Wait for broker polling cycle
	time.Sleep(pollingWaitTime)

	// Verify all messages received
	receivedMsgs := make([]broker.Message, 0, 3)
	for i := 0; i < 3; i++ {
		msg, ok := receiveMessage(t, msgCh, eventTimeout)
		assert.True(t, ok, "should receive message %d", i+1)
		receivedMsgs = append(receivedMsgs, msg)
	}

	// Check all messages were received (order might vary)
	assert.Contains(t, receivedMsgs, msg1)
	assert.Contains(t, receivedMsgs, msg2)
	assert.Contains(t, receivedMsgs, msg3)
}
