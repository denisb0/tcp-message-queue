## Spec
Your task is to write an application which acts as a pub/sub message broker server and communicates via TCP.

Server specifications:
* Accepts TCP connections on 2 ports
  * Publisher port
  * Subscriber port
* The server notifies publishers if a subscriber has connected
* If no subscribers are connected, the server must inform the publishers
* The server sends any messages received from publishers to all connected subscribers

Your code will be evaluated based on it’s readability, maintainability, robustness, documentation and test coverage. Make sure to use git for version control and separate your code chunks into meaningful commits, since your git skills will also be evaluated

## Assumptions and design decisions
* Message format was chosen as a newline delimited strings for simplicity.
* Non-blocking message delivery (dropping messages if channel full) for design and implementation simplicity

## Building and Running

### Build
```bash
make build
```

### Testing
Run unit tests:
```bash
make test-unit
```

Run integration tests:
```bash
make test-integ
```


### Running

Start the server with custom ports:
```bash
make run PUB_PORT=9090 SUB_PORT=9091
```

Run publisher/subscriber with custom ports:
```bash
make run-pub PUB_PORT=9090
make run-sub SUB_PORT=9091
```