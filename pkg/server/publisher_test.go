package server_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/server"
	serverMock "github.com/denisb0/interviews/tcp-message-queue/pkg/server/mock"
	"go.uber.org/mock/gomock"
)

// reader error

type blockingReader struct {
	blockCh chan struct{}
	data    string
	pos     int
	blocked bool
	readErr error
}

func newBlockingReader(data string, readErr error) *blockingReader {
	return &blockingReader{
		blockCh: make(chan struct{}),
		data:    data,
		blocked: true,
		readErr: readErr,
	}
}

func (b *blockingReader) Read(p []byte) (n int, err error) {
	<-b.blockCh // block until unblocked

	if b.readErr != nil {
		return 0, b.readErr
	}

	if b.pos >= len(b.data) {
		return 0, io.EOF
	}

	n = copy(p, b.data[b.pos:])
	b.pos += n
	return n, nil
}

func (b *blockingReader) Unblock() {
	if b.blocked {
		close(b.blockCh)
		b.blocked = false
	}
}

func TestPublisher_RegisterError(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	pubFn := server.NewConnPublisher(testID, brokerMock, nil)

	brokerMock.EXPECT().RegisterPublisher(testID).Return(nil, errors.New("register error"))

	assert.Error(t, pubFn(context.Background()))
}

func TestPublisher_ContextCancellation(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	br := newBlockingReader("test message\n", nil)

	pubFn := server.NewConnPublisher(testID, brokerMock, br)

	eventsCh := make(chan broker.Event)
	brokerMock.EXPECT().RegisterPublisher(testID).Return(eventsCh, nil)
	brokerMock.EXPECT().UnregisterPublisher(testID).Return(nil)

	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- pubFn(ctx)
	}()

	// Cancel context while read is blocked
	cancel()

	err := <-errCh
	assert.ErrorContains(t, err, "context cancelled")
}

func TestPublisher_EventReceived(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	br := newBlockingReader("test message\n", nil)

	pubFn := server.NewConnPublisher(testID, brokerMock, br)

	eventsCh := make(chan broker.Event)
	brokerMock.EXPECT().RegisterPublisher(testID).Return(eventsCh, nil)
	brokerMock.EXPECT().UnregisterPublisher(testID).Return(nil)
	brokerMock.EXPECT().PublishMessage(broker.Message("test message")).Return(nil)

	errCh := make(chan error, 1)
	go func() {
		errCh <- pubFn(context.Background())
	}()

	// Send an event to verify event handling
	eventsCh <- "test-event"

	br.Unblock()

	err := <-errCh
	assert.NoError(t, err)
}

func TestPublisher_ReadError(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	readErr := errors.New("read error")
	br := newBlockingReader("test message\n", readErr)

	pubFn := server.NewConnPublisher(testID, brokerMock, br)

	eventsCh := make(chan broker.Event)
	brokerMock.EXPECT().RegisterPublisher(testID).Return(eventsCh, nil)
	brokerMock.EXPECT().UnregisterPublisher(testID).Return(nil)

	errCh := make(chan error, 1)
	go func() {
		errCh <- pubFn(context.Background())
	}()

	br.Unblock()

	err := <-errCh
	assert.ErrorIs(t, err, readErr)
}
