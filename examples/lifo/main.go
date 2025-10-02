package main

import (
	"fmt"
	"time"

	"go-scheduler/scheduler"
)

func main() {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 100,
		Mode:      "lifo",
	}

	s := scheduler.New(config)

	fmt.Println("Starting LIFO scheduler...")
	fmt.Println("Tasks should execute in reverse order (last scheduled first)")

	s.Run()

	for i := 0; i < 10; i++ {
		taskID := i
		s.Schedule(func() {
			fmt.Printf("Task %d starting\n", taskID)
			time.Sleep(50 * time.Millisecond)
			fmt.Printf("Task %d completed\n", taskID)
		}, taskID)
		
		time.Sleep(10 * time.Millisecond)
	}

	s.WaitForCompletion()

	stats := s.Stats()
	fmt.Printf("\nLIFO scheduler completed:\n")
	fmt.Printf("Tasks scheduled: %d\n", stats.TasksScheduled)
	fmt.Printf("Tasks completed: %d\n", stats.TasksCompleted)
	fmt.Printf("Total time: %v\n", stats.TotalTime)
	fmt.Printf("Average time per task: %v\n", stats.AverageTime)
}
