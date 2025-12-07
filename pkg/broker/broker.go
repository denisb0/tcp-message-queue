package broker

type Message string
type Event string

type Broker struct {
	publishers  map[string]chan Event
	subscribers map[string]chan Message
}

func NewBroker() *Broker {
	return &Broker{
		publishers:  make(map[string]chan Event),
		subscribers: make(map[string]chan Message),
	}
}

func (*Broker) RegisterPublisher(id string) (<-chan Event, error) {
	// TODO implement me
	panic("implement me")
}

func (*Broker) UnregisterPublisher(id string) error {
	// TODO implement me
	panic("implement me")
}

func (*Broker) RegisterSubscriber(id string) (<-chan Message, error) {
	// TODO implement me
	panic("implement me")
}

func (*Broker) UnregisterSubscriber(id string) error {
	// TODO implement me
	panic("implement me")
}

func (*Broker) PublishMessage(msg Message) error {
	// TODO implement me
	panic("implement me")
}
