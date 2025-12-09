package server_test

import (
	"context"
	"errors"
	"testing"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/server"
	serverMock "github.com/denisb0/interviews/tcp-message-queue/pkg/server/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"go.uber.org/mock/gomock"
)

type MockWriter struct {
	mock.Mock
}

func (m *MockWriter) Write(p []byte) (n int, err error) {
	args := m.Called(p)
	return args.Int(0), args.Error(1)
}

func TestSubscriber_RegisterError(t *testing.T) {
	testID := "test_id"

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	brokerMock.EXPECT().RegisterSubscriber(testID).Return(nil, errors.New("register error"))

	assert.Error(t, server.SubscriberWorker(context.Background(), testID, brokerMock, nil))
}

func TestSubscriber_Success(t *testing.T) {
	testID := "test_id"
	testMessage := broker.Message("test message")

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	msgCh := make(chan broker.Message, 1)
	brokerMock.EXPECT().RegisterSubscriber(testID).Return(msgCh, nil)
	brokerMock.EXPECT().UnregisterSubscriber(testID).Return(nil)

	writerMock := &MockWriter{}
	writeDone := make(chan struct{})
	writerMock.On("Write", []byte(testMessage+"\n")).Return(len(testMessage), nil).Run(func(_ mock.Arguments) {
		close(writeDone)
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SubscriberWorker(ctx, testID, brokerMock, writerMock)
	}()

	msgCh <- testMessage
	<-writeDone // wait for write to happen

	cancel()
	err := <-errCh
	assert.NoError(t, err) // error not returned on context cancel
	writerMock.AssertExpectations(t)
}

func TestSubscriber_WriteError(t *testing.T) {
	testID := "test_id"
	testMessage := broker.Message("test message")

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	brokerMock := serverMock.NewMockMessageBroker(ctrl)

	msgCh := make(chan broker.Message, 1)
	brokerMock.EXPECT().RegisterSubscriber(testID).Return(msgCh, nil)
	brokerMock.EXPECT().UnregisterSubscriber(testID).Return(nil)

	writerMock := &MockWriter{}
	writerMock.On("Write", []byte(testMessage+"\n")).Return(0, errors.New("write error"))

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.SubscriberWorker(context.Background(), testID, brokerMock, writerMock)
	}()

	msgCh <- testMessage

	err := <-errCh
	assert.ErrorContains(t, err, "write error")
	writerMock.AssertExpectations(t)
}
