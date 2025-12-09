//go:build integ

package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/buffer"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/server"
	"github.com/denisb0/interviews/tcp-message-queue/tests/testutil"
	"github.com/stretchr/testify/suite"
)

const (
	// Timing - based on broker's 50ms polling interval
	brokerPollingBuffer = 150 * time.Millisecond
	messageTimeout      = 500 * time.Millisecond
	testTimeout         = 5 * time.Second

	// Test server ports
	defaultPubPort = 19000
	defaultSubPort = 19001

	// Buffer sizes
	testBufferSize     = 100
	testChanBufferSize = 10
)

type serverTestSuite struct {
	suite.Suite
	buf    *buffer.Buffer
	br     *broker.Broker
	srv    *server.Server
	ctx    context.Context
	cancel context.CancelFunc
}

func TestServerTestSuite(t *testing.T) {
	suite.Run(t, new(serverTestSuite))
}

func (s *serverTestSuite) SetupTest() {
	s.buf = buffer.NewBuffer(testBufferSize)
	s.br = broker.NewBroker(s.buf, testChanBufferSize)
	var err error
	s.srv, err = server.NewServer(server.Config{
		PubPort: defaultPubPort,
		SubPort: defaultSubPort,
	})
	s.Require().NoError(err)

	s.ctx, s.cancel = context.WithTimeout(context.Background(), testTimeout)

	go s.br.Run(s.ctx)
	go func() {
		s.NoError(s.srv.Start(s.ctx, s.br))
	}()

	// Wait for server TCP listeners to be ready
	time.Sleep(50 * time.Millisecond)
}

func (s *serverTestSuite) TearDownTest() {
	s.cancel()
	time.Sleep(100 * time.Millisecond) // Allow graceful shutdown
}

func (s *serverTestSuite) TestMessageBroadcast() {
	// create subscribers and publishers
	subs := make([]*testutil.TestSubscriber, 3)
	for i := 0; i < 3; i++ {
		subs[i] = testutil.ConnectSubscriber(s.T(), defaultSubPort)
		defer subs[i].Close()
	}

	pub1 := testutil.ConnectPublisher(s.T(), defaultPubPort)
	defer pub1.Close()
	pub2 := testutil.ConnectPublisher(s.T(), defaultPubPort)
	defer pub2.Close()

	time.Sleep(brokerPollingBuffer)

	// send test messages
	pub1.SendMessage(s.T(), "pub1_msg1")
	pub1.SendMessage(s.T(), "pub1_msg2")

	pub2.SendMessage(s.T(), "pub2_msg1")
	pub2.SendMessage(s.T(), "pub2_msg2")

	// wait for distribution
	time.Sleep(brokerPollingBuffer)

	expectedMessageCount := 4

	// Verify subscribers receives all messages
	for i := 0; i < 3; i++ {
		msgs := subs[i].ReceiveMessages(s.T(), expectedMessageCount, messageTimeout)
		s.Require().Len(msgs, expectedMessageCount)
		s.Contains(msgs, "pub1_msg1")
		s.Contains(msgs, "pub1_msg2")
		s.Contains(msgs, "pub2_msg1")
		s.Contains(msgs, "pub2_msg2")

		subs[i].AssertNoMoreMessages(s.T(), messageTimeout)
	}
}

func (s *serverTestSuite) TestSubscriberDisconnectInFlight() {
	// connect clients
	sub1 := testutil.ConnectSubscriber(s.T(), defaultSubPort)
	defer sub1.Close()
	sub2 := testutil.ConnectSubscriber(s.T(), defaultSubPort)
	defer sub2.Close()
	pub := testutil.ConnectPublisher(s.T(), defaultPubPort)
	defer pub.Close()
	time.Sleep(brokerPollingBuffer)

	// send first message
	pub.SendMessage(s.T(), "message1")
	time.Sleep(brokerPollingBuffer)

	// both subscribers should receive message1
	msg1Sub1, ok1, _ := sub1.ReceiveMessage(s.T(), messageTimeout)
	s.Require().True(ok1, "subscriber 1 should receive message1")
	s.Equal("message1", msg1Sub1)

	msg1Sub2, ok2, _ := sub2.ReceiveMessage(s.T(), messageTimeout)
	s.Require().True(ok2, "subscriber 2 should receive message1")
	s.Equal("message1", msg1Sub2)

	// disconnect subscriber 1
	s.NoError(sub1.Close())
	time.Sleep(brokerPollingBuffer * 2)

	// send second message
	pub.SendMessage(s.T(), "message2")
	time.Sleep(brokerPollingBuffer)

	// only subscriber 2 should receive message2
	msg2Sub2, ok3, _ := sub2.ReceiveMessage(s.T(), messageTimeout)
	s.Require().True(ok3, "subscriber 2 should receive message2")
	s.Equal("message2", msg2Sub2)

	// verify no messages for sub1
	_, _, sub1Err := sub1.ReceiveMessage(s.T(), messageTimeout)
	s.Error(sub1Err)

	// verify subscribers have no more messages
	sub2.AssertNoMoreMessages(s.T(), messageTimeout)
	sub1.AssertNoMoreMessages(s.T(), messageTimeout)
}
