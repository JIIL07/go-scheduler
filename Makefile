.PHONY: build test run demo clean install lint format

build:
	@echo "Building go-scheduler CLI..."
	@go build -o bin/go-scheduler cli/main.go

test:
	@echo "Running tests..."
	@go test -v ./tests/...

test-race:
	@echo "Running tests with race detection..."
	@go test -race -v ./tests/...

bench:
	@echo "Running benchmarks..."
	@go test -bench=. -benchmem ./tests/...

demo:
	@echo "Running simple demo..."
	@go run examples/simple.go

demo-priority:
	@echo "Running priority demo..."
	@go run examples/priority.go

demo-workstealing:
	@echo "Running work-stealing demo..."
	@go run examples/workstealing.go

run-viz:
	@echo "Running CLI with visualization..."
	@go run cli/main.go --tasks=100 --workers=4 --mode=workstealing --visualize

run-fifo:
	@go run cli/main.go --tasks=50 --workers=2 --mode=fifo

run-priority:
	@go run cli/main.go --tasks=50 --workers=2 --mode=priority

run-workstealing:
	@go run cli/main.go --tasks=100 --workers=4 --mode=workstealing

perf:
	@echo "Running performance test..."
	@go run cli/main.go --tasks=10000 --workers=16 --mode=workstealing

install:
	@echo "Installing dependencies..."
	@go mod tidy
	@go mod download

format:
	@echo "Formatting code..."
	@go fmt ./...

lint:
	@echo "Linting code..."
	@go vet ./...

clean:
	@echo "Cleaning build artifacts..."
	@rm -rf bin/
	@go clean

demo-all: demo demo-priority demo-workstealing
check: format lint test
all: clean install check build

help:
	@echo "Available targets:"
	@echo "  build          - Build the CLI binary"
	@echo "  test           - Run tests"
	@echo "  test-race      - Run tests with race detection"
	@echo "  bench          - Run benchmarks"
	@echo "  demo           - Run simple demo"
	@echo "  demo-priority  - Run priority demo"
	@echo "  demo-workstealing - Run work-stealing demo"
	@echo "  run-viz        - Run CLI with visualization"
	@echo "  run-fifo       - Run CLI in FIFO mode"
	@echo "  run-priority   - Run CLI in priority mode"
	@echo "  run-workstealing - Run CLI in work-stealing mode"
	@echo "  perf           - Run performance test"
	@echo "  install        - Install dependencies"
	@echo "  format         - Format code"
	@echo "  lint           - Lint code"
	@echo "  clean          - Clean build artifacts"
	@echo "  demo-all       - Run all demos"
	@echo "  check          - Run format, lint, and test"
	@echo "  all            - Full build and test"
	@echo "  help           - Show this help"
