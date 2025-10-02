package tests

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"go-scheduler/scheduler"
)

func TestLockFreeQueue(t *testing.T) {
	queue := scheduler.NewLockFreeQueue()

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

	expectedOrder := []int{1, 2, 3}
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

func TestLockFreeStack(t *testing.T) {
	stack := scheduler.NewLockFreeStack()

	tasks := []scheduler.Task{
		{ID: 1, Function: func() {}, Priority: 1, Created: time.Now()},
		{ID: 2, Function: func() {}, Priority: 1, Created: time.Now()},
		{ID: 3, Function: func() {}, Priority: 1, Created: time.Now()},
	}

	for _, task := range tasks {
		stack.Push(task)
	}

	if stack.Len() != 3 {
		t.Errorf("Expected stack length 3, got %d", stack.Len())
	}

	expectedOrder := []int{3, 2, 1}
	for i, expectedID := range expectedOrder {
		task, ok := stack.Pop()
		if !ok {
			t.Errorf("Expected to pop task %d, but stack was empty", i)
			continue
		}
		if task.ID != expectedID {
			t.Errorf("Expected task ID %d, got %d", expectedID, task.ID)
		}
	}

	if !stack.Empty() {
		t.Error("Expected stack to be empty")
	}
}

func TestLockFreeConcurrency(t *testing.T) {
	queue := scheduler.NewLockFreeQueue()
	numGoroutines := 100
	tasksPerGoroutine := 100

	var wg sync.WaitGroup

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(start int) {
			defer wg.Done()
			for j := 0; j < tasksPerGoroutine; j++ {
				task := scheduler.Task{
					ID:       start*tasksPerGoroutine + j,
					Function: func() {},
					Priority: 1,
					Created:  time.Now(),
				}
				queue.Push(task)
			}
		}(i)
	}

	wg.Wait()

	expectedCount := numGoroutines * tasksPerGoroutine
	if queue.Len() != expectedCount {
		t.Errorf("Expected %d tasks, got %d", expectedCount, queue.Len())
	}

	results := make([]int, expectedCount)
	var resultMutex sync.Mutex
	var resultIndex int

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				task, ok := queue.Pop()
				if !ok {
					break
				}

				resultMutex.Lock()
				if resultIndex < len(results) {
					results[resultIndex] = task.ID
					resultIndex++
				}
				resultMutex.Unlock()
			}
		}()
	}

	wg.Wait()

	if resultIndex != expectedCount {
		t.Errorf("Expected to extract %d tasks, got %d", expectedCount, resultIndex)
	}

	if !queue.Empty() {
		t.Error("Expected queue to be empty after extraction")
	}
}

func TestLockFreeScheduler(t *testing.T) {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 100,
		Mode:      "lockfree-fifo",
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

	if len(executionOrder) != 5 {
		t.Errorf("Expected 5 tasks executed, got %d", len(executionOrder))
	}

	stats := s.Stats()
	if stats.TasksScheduled != 5 {
		t.Errorf("Expected 5 tasks scheduled, got %d", stats.TasksScheduled)
	}
	if stats.TasksCompleted != 5 {
		t.Errorf("Expected 5 tasks completed, got %d", stats.TasksCompleted)
	}
}

func BenchmarkLockFreeVsMutex(b *testing.B) {
	b.Run("LockFree", func(b *testing.B) {
		queue := scheduler.NewLockFreeQueue()
		b.ResetTimer()

		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				task := scheduler.Task{ID: 1, Function: func() {}}
				queue.Push(task)
				queue.Pop()
			}
		})
	})

	b.Run("Mutex", func(b *testing.B) {
		queue := scheduler.NewFIFOQueue()
		b.ResetTimer()

		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				task := scheduler.Task{ID: 1, Function: func() {}}
				queue.Push(task)
				queue.Pop()
			}
		})
	})
}

func TestLockFreeMemoryUsage(t *testing.T) {
	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)
	
	queue := scheduler.NewLockFreeQueue()
	
	for i := 0; i < 10000; i++ {
		task := scheduler.Task{ID: i, Function: func() {}}
		queue.Push(task)
	}
	
	var m2 runtime.MemStats
	runtime.ReadMemStats(&m2)
	memDuringUse := m2.Alloc
	
	for i := 0; i < 10000; i++ {
		queue.Pop()
	}
	
	runtime.GC()
	var m3 runtime.MemStats
	runtime.ReadMemStats(&m3)
	
	t.Logf("Memory before: %d bytes", m1.Alloc)
	t.Logf("Memory during use: %d bytes", memDuringUse)
	t.Logf("Memory after: %d bytes", m3.Alloc)
	
	if memDuringUse > m1.Alloc+10*1024*1024 {
		t.Errorf("Too much memory used during operation: %d bytes", memDuringUse-m1.Alloc)
	}
}
