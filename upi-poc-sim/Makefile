BIN_DIR := bin
SERVICES := pu-service bank-sim loadgen-agent lag-probe urcs-sim ctl

.PHONY: all build test-unit test-all vet tidy images compose-up compose-down clean

all: vet test-unit build

build:
	@mkdir -p $(BIN_DIR)
	@for s in $(SERVICES); do \
		echo "Building $$s..."; \
		CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BIN_DIR)/$$s ./cmd/$$s; \
	done

vet:
	go vet ./...

test-unit:
	go test -v -short ./...

test-all:
	go test -v ./...

tidy:
	go mod tidy

images:
	@TAG=$${GIT_TAG:-dev}; \
	for s in $(SERVICES); do \
		echo "Building image upi-poc/$$s:$$TAG..."; \
		docker build -f deploy/docker/Dockerfile --build-arg SERVICE=$$s -t upi-poc/$$s:$$TAG .; \
	done

compose-up:
	docker compose -f deploy/compose/docker-compose.yml up -d --build

compose-down:
	docker compose -f deploy/compose/docker-compose.yml down -v

clean:
	rm -rf $(BIN_DIR)
