BINARY_NAME=tcp-message-queue
BINARY_PATH=./bin/$(BINARY_NAME)
MAIN_PATH=./cmd
PUB_PORT ?= 8080
SUB_PORT ?= 8081

all: clean build

lint:
	go vet ./...
	go fmt ./...

build:
	@mkdir -p ./bin
	go build -o $(BINARY_PATH) $(MAIN_PATH)

test-unit:
	go test -race -cover ./pkg/...

test-integ:
	go test -v -tags=integ -timeout=30s ./tests/integration/...

run: build
	$(BINARY_PATH) server --publishers=$(PUB_PORT) --subscribers=$(SUB_PORT)

run-pub: build
	$(BINARY_PATH) publisher --port=$(PUB_PORT)

run-sub: build
	$(BINARY_PATH) subscriber --port=$(SUB_PORT)

clean:
	@rm -rf ./bin
	go clean
