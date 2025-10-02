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
		Mode:      "priority",
	}

	s := scheduler.New(config)

	fmt.Println("Starting priority scheduler...")
	fmt.Println("Tasks should execute in priority order (1=highest, 5=lowest)")

	s.Run()

	tasks := []struct {
		id       int
		priority int
		name     string
	}{
		{1, 5, "Low priority task"},
		{2, 1, "High priority task"},
		{3, 3, "Medium priority task"},
		{4, 2, "Very high priority task"},
		{5, 4, "Low-medium priority task"},
	}

	for _, task := range tasks {
		taskID := task.id
		taskName := task.name
		priority := task.priority

		s.Schedule(func() {
			fmt.Printf("Executing: %s (Priority: %d, ID: %d)\n", taskName, priority, taskID)
			time.Sleep(200 * time.Millisecond)
		}, taskID, priority)
	}

	s.WaitForCompletion()

	stats := s.Stats()
	fmt.Printf("\nPriority scheduler completed:\n")
	fmt.Printf("Tasks scheduled: %d\n", stats.TasksScheduled)
	fmt.Printf("Tasks completed: %d\n", stats.TasksCompleted)
	fmt.Printf("Total time: %v\n", stats.TotalTime)
}
