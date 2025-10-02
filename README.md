# go-scheduler

> **Your own goroutine scheduler - without using `go` keyword**

A custom goroutine scheduler implementation that demonstrates deep understanding of Go's internal mechanics. This project replaces Go's built-in scheduler with our own implementation, showing mastery of concurrency patterns, work-stealing algorithms, and runtime internals.

## 🚀 What makes this special?

- **No `go func()`** - We implement our own scheduling mechanism
- **Work-stealing algorithm** - Like Go's runtime GMP model
- **Multiple scheduling modes** - FIFO, LIFO, Priority, Work-stealing, Lock-free, Distributed
- **Real-time visualization** - See tasks being distributed live
- **Production-ready** - Comprehensive tests and benchmarks

## 🎯 Why this matters

| What others do | What you do with go-scheduler |
|----------------|-------------------------------|
| Write `go func()` and hope Go distributes well | Write a scheduler that decides how Go distributes tasks |
| Use GMP model as black box | Understand and implement GMP-like algorithms |
| Think "goroutine = lightweight thread" | Prove "goroutine = abstraction you can rewrite" |

## 🏗️ Architecture

```
go-scheduler/
├── scheduler/           # Core scheduler implementation
│   ├── scheduler.go     # Main scheduler interface
│   ├── worker.go        # Worker pool and execution logic
│   ├── queue.go         # FIFO, Priority, Work-stealing queues
│   ├── types.go         # Core data structures
│   └── errors.go        # Error definitions
├── cli/                 # Command-line interface
│   └── main.go          # CLI with visualization
├── examples/            # Usage examples
│   ├── simple/          # Basic FIFO usage
│   ├── lifo/            # LIFO (stack) scheduling
│   ├── priority/        # Priority scheduling
│   ├── workstealing/    # Work-stealing demo
│   ├── lockfree/        # Lock-free performance demo
│   └── distributed/     # Distributed scheduling cluster
└── tests/               # Comprehensive test suite
```

## 🚀 Quick Start

### Installation

```bash
git clone https://github.com/JIIL07/go-scheduler
cd go-scheduler
go mod tidy
```

### Basic Usage

```go
package main

import (
    "fmt"
    "time"
    "github.com/JIIL07/go-scheduler/scheduler"
)

func main() {
    config := scheduler.Config{
        Workers:   4,
        QueueSize: 100,
        Mode:      "fifo",
    }

    s := scheduler.New(config)

    for i := 0; i < 10; i++ {
        taskID := i
        s.Schedule(func() {
            fmt.Printf("Task %d executed\n", taskID)
            time.Sleep(100 * time.Millisecond)
        }, taskID)
    }

    s.Run()
    s.WaitForCompletion()
}
```

### CLI Usage

```bash
# Basic run
go run cli/main.go --tasks=100 --workers=4

# Priority scheduling
go run cli/main.go --tasks=50 --workers=2 --mode=priority

# Work-stealing with visualization
go run cli/main.go --tasks=1000 --workers=8 --mode=workstealing --visualize
```

## 🎨 Scheduling Modes

### 1. FIFO (First In, First Out)
```go
config := scheduler.Config{Mode: "fifo"}
```
- Simple queue-based scheduling
- Tasks execute in submission order
- Good for batch processing

### 2. LIFO (Last In, First Out)
```go
config := scheduler.Config{Mode: "lifo"}
```
- Stack-based scheduling
- Last scheduled task executes first
- Useful for recursive algorithms and depth-first processing

### 3. Priority
```go
config := scheduler.Config{Mode: "priority"}
```
- Tasks with lower priority numbers execute first
- Uses heap-based priority queue
- Perfect for real-time systems

### 4. Work-Stealing
```go
config := scheduler.Config{Mode: "workstealing"}
```
- Workers steal tasks from each other when idle
- Implements Go's GMP model algorithm
- Optimal for mixed workloads

### 5. Lock-Free
```go
config := scheduler.Config{Mode: "lockfree-fifo"} // or "lockfree-lifo"
```
- Zero-lock data structures using atomic operations
- Maximum performance under high contention
- Perfect for high-throughput scenarios

### 6. Distributed
```go
ds := scheduler.NewDistributedScheduler(config, "node-1", "localhost:8080")
ds.JoinCluster([]string{"node-2:8081", "node-3:8082"})

ds.ScheduleSerializableTask("compute", map[string]interface{}{
    "iterations": 1000,
}, taskID, priority)
```
- Tasks distributed across multiple nodes with serialization
- Gossip protocol for automatic node discovery  
- Leader election and intelligent load balancing
- Fault tolerance with failure detection
- Real-time metrics and monitoring

## 📊 Real-time Visualization

```bash
go run cli/main.go --tasks=1000 --workers=4 --visualize
```

```
=== Go-Scheduler Live View ===
Mode: workstealing | Workers: 4 | Tasks: 847/1000
Progress: [████████████████████████████████████████████████] 84.7%
Throughput: 125.3 tasks/sec
```

## 🧪 Testing

```bash
# Run all tests
go test ./...

# Run benchmarks
go test -bench=. ./...

# Run with race detection
go test -race ./...
```

## 📈 Performance

Benchmark results on typical hardware:

```
BenchmarkFIFOScheduler-8          10000    125.4 μs/op
BenchmarkWorkStealingScheduler-8  10000    98.7 μs/op
BenchmarkPriorityScheduler-8      10000    156.2 μs/op
```

## 🔧 Configuration Options

```go
type Config struct {
    Workers     int           // Number of worker goroutines
    QueueSize   int           // Queue size per worker
    Mode        string        // "fifo", "lifo", "priority", "workstealing", "lockfree-fifo", "lockfree-lifo"
    TimeSlice   time.Duration // Time slice for tasks
    Visualize   bool          // Enable real-time visualization
}
```

## 🤝 Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

---

> *"I don't just use Go's scheduler. I wrote my own."*
