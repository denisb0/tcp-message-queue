package buffer

import (
	"errors"
	"sync"

	"github.com/denisb0/interviews/tcp-message-queue/pkg/broker"
)

type Buffer struct {
	maxSize  int
	messages []broker.Message
	mu       sync.RWMutex
}

// NewBuffer just a slice for simplicity of implementation
func NewBuffer(maxSize int) *Buffer {
	return &Buffer{
		maxSize:  maxSize,
		messages: make([]broker.Message, 0, maxSize),
	}
}

func (b *Buffer) Push(message broker.Message) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.messages) >= b.maxSize {
		return errors.New("buffer is full")
	}

	b.messages = append(b.messages, message)
	return nil
}

func (b *Buffer) PopAll() []broker.Message {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.messages) == 0 {
		return nil
	}

	result := make([]broker.Message, len(b.messages))
	copy(result, b.messages)
	b.messages = b.messages[:0]

	return result
}

func (b *Buffer) Count() int {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return len(b.messages)
}
