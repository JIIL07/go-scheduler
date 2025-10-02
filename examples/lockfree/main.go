package main

import (
	"fmt"
	"sync"
	"time"

	"go-scheduler/scheduler"
)

func main() {
	fmt.Println("=== Lock-Free Scheduler Benchmark ===")
	
	modes := []string{"fifo", "lockfree-fifo", "lifo", "lockfree-lifo"}
	
	for _, mode := range modes {
		fmt.Printf("\nTesting %s mode:\n", mode)
		benchmarkMode(mode)
	}
}

func benchmarkMode(mode string) {
	config := scheduler.Config{
		Workers:   4,
		QueueSize: 1000,
		Mode:      mode,
	}

	s := scheduler.New(config)
	s.Run()

	start := time.Now()
	var wg sync.WaitGroup
	
	numProducers := 10
	tasksPerProducer := 100
	
	for i := 0; i < numProducers; i++ {
		wg.Add(1)
		go func(producerID int) {
			defer wg.Done()
			
			for j := 0; j < tasksPerProducer; j++ {
				taskID := producerID*tasksPerProducer + j
				s.Schedule(func() {
					time.Sleep(time.Microsecond * 100)
				}, taskID)
			}
		}(i)
	}
	
	wg.Wait()
	s.WaitForCompletion()
	
	elapsed := time.Since(start)
	stats := s.Stats()
	
	fmt.Printf("  Tasks: %d\n", stats.TasksCompleted)
	fmt.Printf("  Time: %v\n", elapsed)
	fmt.Printf("  Throughput: %.2f tasks/sec\n", float64(stats.TasksCompleted)/elapsed.Seconds())
	fmt.Printf("  Avg task time: %v\n", stats.AverageTime)
}
