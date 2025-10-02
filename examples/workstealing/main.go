package main

import (
	"fmt"
	"math/rand"
	"time"

	"go-scheduler/scheduler"
)

func main() {
	config := scheduler.Config{
		Workers:   4,
		QueueSize: 100,
		Mode:      "workstealing",
	}

	s := scheduler.New(config)

	fmt.Println("Starting work-stealing scheduler...")
	fmt.Println("This demonstrates how workers can steal tasks from each other")

	s.Run()

	for i := 0; i < 20; i++ {
		taskID := i
		workDuration := time.Duration(rand.Intn(100)) * time.Millisecond

		s.Schedule(func() {
			fmt.Printf("Task %d starting (duration: %v)\n", taskID, workDuration)
			time.Sleep(workDuration)
			fmt.Printf("Task %d completed\n", taskID)
		}, taskID)
	}

	s.WaitForCompletion()

	stats := s.Stats()
	fmt.Printf("\nWork-stealing scheduler completed:\n")
	fmt.Printf("Tasks scheduled: %d\n", stats.TasksScheduled)
	fmt.Printf("Tasks completed: %d\n", stats.TasksCompleted)
	fmt.Printf("Total time: %v\n", stats.TotalTime)
	fmt.Printf("Workers active: %d\n", stats.WorkersActive)
}
