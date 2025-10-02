package tests

import (
	"sync"
	"testing"
	"time"

	"go-scheduler/scheduler"
)

func TestLIFOQueue(t *testing.T) {
	queue := scheduler.NewLIFOQueue()

	tasks := []scheduler.Task{
		{ID: 1, Function: func() {}, Priority: 1, Created: time.Now()},
		{ID: 2, Function: func() {}, Priority: 1, Created: time.Now()},
		{ID: 3, Function: func() {}, Priority: 1, Created: time.Now()},
	}

	for _, task := range tasks {
		queue.Push(task)
	}

	if queue.Len() != 3 {
		t.Errorf("Expected queue length 3, got %d", queue.Len())
	}

	expectedOrder := []int{3, 2, 1}
	for i, expectedID := range expectedOrder {
		task, ok := queue.Pop()
		if !ok {
			t.Errorf("Expected to pop task %d, but queue was empty", i)
			continue
		}
		if task.ID != expectedID {
			t.Errorf("Expected task ID %d, got %d", expectedID, task.ID)
		}
	}

	if !queue.Empty() {
		t.Error("Expected queue to be empty")
	}
}

func TestLIFOScheduler(t *testing.T) {
	config := scheduler.Config{
		Workers:   1,
		QueueSize: 100,
		Mode:      "lifo",
	}

	s := scheduler.New(config)
	s.Run()

	var executionOrder []int
	var mutex sync.Mutex

	for i := 0; i < 5; i++ {
		taskID := i
		s.Schedule(func() {
			mutex.Lock()
			executionOrder = append(executionOrder, taskID)
			mutex.Unlock()
			time.Sleep(10 * time.Millisecond)
		}, taskID)
	}

	s.WaitForCompletion()

	expectedOrder := []int{4, 3, 2, 1, 0}
	if len(executionOrder) != len(expectedOrder) {
		t.Errorf("Expected %d tasks, got %d", len(expectedOrder), len(executionOrder))
		return
	}

	for i, expected := range expectedOrder {
		if i >= len(executionOrder) || executionOrder[i] != expected {
			t.Errorf("Expected task %d at position %d, got %d", expected, i, executionOrder[i])
		}
	}

	stats := s.Stats()
	if stats.TasksScheduled != 5 {
		t.Errorf("Expected 5 tasks scheduled, got %d", stats.TasksScheduled)
	}
	if stats.TasksCompleted != 5 {
		t.Errorf("Expected 5 tasks completed, got %d", stats.TasksCompleted)
	}
}
