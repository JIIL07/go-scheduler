package tests

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-scheduler/scheduler"
)

func TestFIFOScheduler(t *testing.T) {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 100,
		Mode:      "fifo",
	}

	s := scheduler.New(config)

	var completed int32
	var order []int
	var orderMutex sync.Mutex

	s.Run()

	for i := 0; i < 10; i++ {
		taskID := i
		s.Schedule(func() {
			time.Sleep(time.Millisecond)
			atomic.AddInt32(&completed, 1)

			orderMutex.Lock()
			order = append(order, taskID)
			orderMutex.Unlock()
		}, taskID)
	}

	s.WaitForCompletion()

	if completed != 10 {
		t.Errorf("Expected 10 completed tasks, got %d", completed)
	}

	if len(order) != 10 {
		t.Errorf("Expected 10 tasks in order, got %d", len(order))
	}
}

func TestPriorityScheduler(t *testing.T) {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 100,
		Mode:      "priority",
	}

	s := scheduler.New(config)

	var completed int32
	var order []int
	var orderMutex sync.Mutex

	priorities := []int{3, 1, 5, 2, 4}

	s.Run()

	for i, priority := range priorities {
		taskID := i
		s.Schedule(func() {
			time.Sleep(time.Millisecond)
			atomic.AddInt32(&completed, 1)

			orderMutex.Lock()
			order = append(order, taskID)
			orderMutex.Unlock()
		}, taskID, priority)
	}

	s.WaitForCompletion()

	if completed != 5 {
		t.Errorf("Expected 5 completed tasks, got %d", completed)
	}

	expectedOrder := []int{1, 3, 0, 4, 2}
	if len(order) != len(expectedOrder) {
		t.Errorf("Expected %d tasks in order, got %d", len(expectedOrder), len(order))
	}
}

func TestWorkStealingScheduler(t *testing.T) {
	config := scheduler.Config{
		Workers:   4,
		QueueSize: 100,
		Mode:      "workstealing",
	}

	s := scheduler.New(config)

	var completed int32

	s.Run()

	for i := 0; i < 100; i++ {
		taskID := i
		s.Schedule(func() {
			time.Sleep(time.Microsecond * 100)
			atomic.AddInt32(&completed, 1)
		}, taskID)
	}

	s.WaitForCompletion()

	if completed != 100 {
		t.Errorf("Expected 100 completed tasks, got %d", completed)
	}
}

func TestSchedulerStats(t *testing.T) {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 100,
		Mode:      "fifo",
	}

	s := scheduler.New(config)

	s.Run()

	for i := 0; i < 5; i++ {
		s.Schedule(func() {
			time.Sleep(time.Millisecond)
		}, i)
	}

	s.WaitForCompletion()

	stats := s.Stats()

	if stats.TasksScheduled != 5 {
		t.Errorf("Expected 5 scheduled tasks, got %d", stats.TasksScheduled)
	}

	if stats.TasksCompleted != 5 {
		t.Errorf("Expected 5 completed tasks, got %d", stats.TasksCompleted)
	}

	if stats.WorkersActive != 2 {
		t.Errorf("Expected 2 active workers, got %d", stats.WorkersActive)
	}
}

func TestSchedulerStop(t *testing.T) {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 100,
		Mode:      "fifo",
	}

	s := scheduler.New(config)

	var completed int32

	for i := 0; i < 100; i++ {
		s.Schedule(func() {
			time.Sleep(time.Millisecond)
			atomic.AddInt32(&completed, 1)
		}, i)
	}

	s.Run()

	time.Sleep(10 * time.Millisecond)
	s.Stop()

	time.Sleep(50 * time.Millisecond)

	if completed == 100 {
		t.Error("Expected some tasks to be stopped, but all completed")
	}
}

func TestConcurrentScheduling(t *testing.T) {
	config := scheduler.Config{
		Workers:   4,
		QueueSize: 1000,
		Mode:      "fifo",
	}

	s := scheduler.New(config)

	var completed int32
	var wg sync.WaitGroup

	s.Run()

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(batch int) {
			defer wg.Done()

			for j := 0; j < 10; j++ {
				taskID := batch*10 + j
				s.Schedule(func() {
					time.Sleep(time.Microsecond)
					atomic.AddInt32(&completed, 1)
				}, taskID)
			}
		}(i)
	}

	wg.Wait()
	s.WaitForCompletion()

	if completed != 100 {
		t.Errorf("Expected 100 completed tasks, got %d", completed)
	}
}

func BenchmarkFIFOScheduler(b *testing.B) {
	config := scheduler.Config{
		Workers:   4,
		QueueSize: 10000,
		Mode:      "fifo",
	}

	s := scheduler.New(config)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		s.Schedule(func() {
		}, i)
	}

	s.Run()
	s.WaitForCompletion()
}

func BenchmarkWorkStealingScheduler(b *testing.B) {
	config := scheduler.Config{
		Workers:   4,
		QueueSize: 10000,
		Mode:      "workstealing",
	}

	s := scheduler.New(config)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		s.Schedule(func() {
		}, i)
	}

	s.Run()
	s.WaitForCompletion()
}
