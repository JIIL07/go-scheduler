package tests

import (
	"testing"
	"time"

	"go-scheduler/scheduler"
)

func TestFIFOQueue(t *testing.T) {
	q := scheduler.NewFIFOQueue()

	if !q.Empty() {
		t.Error("New queue should be empty")
	}

	if q.Len() != 0 {
		t.Error("New queue should have length 0")
	}

	task1 := scheduler.Task{ID: 1, Function: func() {}, Created: time.Now()}
	task2 := scheduler.Task{ID: 2, Function: func() {}, Created: time.Now()}

	q.Push(task1)
	q.Push(task2)

	if q.Empty() {
		t.Error("Queue should not be empty after pushing")
	}

	if q.Len() != 2 {
		t.Errorf("Expected length 2, got %d", q.Len())
	}

	popped, ok := q.Pop()
	if !ok {
		t.Error("Should be able to pop from non-empty queue")
	}

	if popped.ID != 1 {
		t.Errorf("Expected task ID 1, got %d", popped.ID)
	}

	if q.Len() != 1 {
		t.Errorf("Expected length 1, got %d", q.Len())
	}

	popped, ok = q.Pop()
	if !ok {
		t.Error("Should be able to pop second task")
	}

	if popped.ID != 2 {
		t.Errorf("Expected task ID 2, got %d", popped.ID)
	}

	if !q.Empty() {
		t.Error("Queue should be empty after popping all tasks")
	}

	_, ok = q.Pop()
	if ok {
		t.Error("Should not be able to pop from empty queue")
	}
}

func TestPriorityQueue(t *testing.T) {
	pq := scheduler.NewPriorityQueue()

	if !pq.Empty() {
		t.Error("New priority queue should be empty")
	}

	task1 := scheduler.Task{ID: 1, Priority: 3, Function: func() {}, Created: time.Now()}
	task2 := scheduler.Task{ID: 2, Priority: 1, Function: func() {}, Created: time.Now()}
	task3 := scheduler.Task{ID: 3, Priority: 2, Function: func() {}, Created: time.Now()}

	pq.PushTask(task1)
	pq.PushTask(task2)
	pq.PushTask(task3)

	if pq.Len() != 3 {
		t.Errorf("Expected length 3, got %d", pq.Len())
	}

	popped, ok := pq.PopTask()
	if !ok {
		t.Error("Should be able to pop from non-empty queue")
	}

	if popped.Priority != 1 {
		t.Errorf("Expected priority 1, got %d", popped.Priority)
	}

	popped, ok = pq.PopTask()
	if !ok {
		t.Error("Should be able to pop second task")
	}

	if popped.Priority != 2 {
		t.Errorf("Expected priority 2, got %d", popped.Priority)
	}

	popped, ok = pq.PopTask()
	if !ok {
		t.Error("Should be able to pop third task")
	}

	if popped.Priority != 3 {
		t.Errorf("Expected priority 3, got %d", popped.Priority)
	}

	if !pq.Empty() {
		t.Error("Queue should be empty after popping all tasks")
	}
}

func TestWorkStealingQueue(t *testing.T) {
	wsq := scheduler.NewWorkStealingQueue()

	if !wsq.Empty() {
		t.Error("New work stealing queue should be empty")
	}

	task1 := scheduler.Task{ID: 1, Function: func() {}, Created: time.Now()}
	task2 := scheduler.Task{ID: 2, Function: func() {}, Created: time.Now()}
	task3 := scheduler.Task{ID: 3, Function: func() {}, Created: time.Now()}

	wsq.Push(task1)
	wsq.Push(task2)
	wsq.Push(task3)

	if wsq.Len() != 3 {
		t.Errorf("Expected length 3, got %d", wsq.Len())
	}

	popped, ok := wsq.Pop()
	if !ok {
		t.Error("Should be able to pop from non-empty queue")
	}

	if popped.ID != 3 {
		t.Errorf("Expected task ID 3 (LIFO), got %d", popped.ID)
	}

	stolen, ok := wsq.Steal()
	if !ok {
		t.Error("Should be able to steal from non-empty queue")
	}

	if stolen.ID != 1 {
		t.Errorf("Expected task ID 1 (FIFO for stealing), got %d", stolen.ID)
	}

	if wsq.Len() != 1 {
		t.Errorf("Expected length 1, got %d", wsq.Len())
	}

	popped, ok = wsq.Pop()
	if !ok {
		t.Error("Should be able to pop last task")
	}

	if popped.ID != 2 {
		t.Errorf("Expected task ID 2, got %d", popped.ID)
	}

	if !wsq.Empty() {
		t.Error("Queue should be empty after popping all tasks")
	}
}

func BenchmarkFIFOQueue(b *testing.B) {
	q := scheduler.NewFIFOQueue()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		task := scheduler.Task{ID: i, Function: func() {}, Created: time.Now()}
		q.Push(task)
	}

	for i := 0; i < b.N; i++ {
		q.Pop()
	}
}

func BenchmarkPriorityQueue(b *testing.B) {
	pq := scheduler.NewPriorityQueue()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		task := scheduler.Task{ID: i, Priority: i % 5, Function: func() {}, Created: time.Now()}
		pq.PushTask(task)
	}

	for i := 0; i < b.N; i++ {
		pq.PopTask()
	}
}

func BenchmarkWorkStealingQueue(b *testing.B) {
	wsq := scheduler.NewWorkStealingQueue()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		task := scheduler.Task{ID: i, Function: func() {}, Created: time.Now()}
		wsq.Push(task)
	}

	for i := 0; i < b.N; i++ {
		wsq.Pop()
	}
}
