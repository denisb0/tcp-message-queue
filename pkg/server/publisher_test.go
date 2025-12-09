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

type blockingReader struct {
	readCh chan string
	errCh  chan error
}

func newBlockingReader() *blockingReader {
	return &blockingReader{
		readCh: make(chan string),
		errCh:  make(chan error),
	}
}

func (b *blockingReader) Read(p []byte) (n int, err error) {
	select {
	case msg := <-b.readCh:
		n = copy(p, msg)
		return n, nil
	case err := <-b.errCh:
		return 0, err
	}
}

func (b *blockingReader) write(s string) {
	b.readCh <- s + "\n"
}

func (b *blockingReader) err(err error) {
	b.errCh <- err
}

func TestPublisher_RegisterError(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	brokerMock.EXPECT().RegisterPublisher(testID).Return(nil, errors.New("register error"))

	assert.Error(t, server.PublisherWorker(context.Background(), testID, brokerMock, nil))
}

func TestPublisher_ContextCancellation(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	rdr := newBlockingReader()

	eventsCh := make(chan broker.Event)
	brokerMock.EXPECT().RegisterPublisher(testID).Return(eventsCh, nil)
	brokerMock.EXPECT().UnregisterPublisher(testID).Return(nil)

	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.PublisherWorker(ctx, testID, brokerMock, rdr)
	}()

	// Cancel context while read is blocked
	cancel()

	err := <-errCh
	assert.NoError(t, err) // error not returned on context cancel
}

func TestPublisher_EventReceived(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	rdr := newBlockingReader()

	eventsCh := make(chan broker.Event)
	brokerMock.EXPECT().RegisterPublisher(testID).Return(eventsCh, nil)
	brokerMock.EXPECT().UnregisterPublisher(testID).Return(nil)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.PublisherWorker(context.Background(), testID, brokerMock, rdr)
	}()

	// Send an event to verify event handling
	eventsCh <- "test-event"
	rdr.err(io.EOF)

	err := <-errCh
	assert.NoError(t, err)
}

func TestPublisher_MessageReceived(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	rdr := newBlockingReader()

	eventsCh := make(chan broker.Event)
	brokerMock.EXPECT().RegisterPublisher(testID).Return(eventsCh, nil)
	brokerMock.EXPECT().UnregisterPublisher(testID).Return(nil)
	brokerMock.EXPECT().PublishMessage(broker.Message("test message")).Return(nil)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.PublisherWorker(context.Background(), testID, brokerMock, rdr)
	}()

	rdr.write("test message")
	rdr.err(io.EOF)

	err := <-errCh
	assert.NoError(t, err)
}

func TestPublisher_ReadError(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	readErr := errors.New("read error")
	rdr := newBlockingReader()

	eventsCh := make(chan broker.Event)
	brokerMock.EXPECT().RegisterPublisher(testID).Return(eventsCh, nil)
	brokerMock.EXPECT().UnregisterPublisher(testID).Return(nil)

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.PublisherWorker(context.Background(), testID, brokerMock, rdr)
	}()

	rdr.err(readErr)

	err := <-errCh
	assert.ErrorIs(t, err, readErr)
}
