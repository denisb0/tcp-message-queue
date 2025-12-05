BINARY_NAME=tcp-message-queue
BINARY_PATH=./bin/$(BINARY_NAME)
MAIN_PATH=./cmd

all: clean build

lint:
	go vet ./...
	go fmt ./...

build:
	@mkdir -p ./bin
	go build -o $(BINARY_PATH) $(MAIN_PATH)

test-unit:
	go test -v -race -cover ./...

run: build
	$(BINARY_PATH) server

clean:
	@rm -rf ./bin
	go clean
