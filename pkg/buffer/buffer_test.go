package buffer_test

import (
	"fmt"
	"testing"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
	"github.com/denisb0/interviews/tcp-message-queue/pkg/buffer"
	"github.com/stretchr/testify/assert"
)

func TestBuffer(t *testing.T) {
	buf := buffer.NewBuffer(3)

	for i := 0; i < 3; i++ {
		assert.NoError(t, buf.Push(broker.Message(fmt.Sprintf("msg%d", i))))
	}
	assert.Error(t, buf.Push("msg3"))
	assert.Equal(t, 3, buf.Count())

	msgs := buf.PopAll()
	assert.Equal(t, 0, buf.Count())
	assert.Equal(t, []broker.Message{"msg0", "msg1", "msg2"}, msgs)

	assert.NoError(t, buf.Push("msg4"))
	assert.Equal(t, 1, buf.Count())
}
