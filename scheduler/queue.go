package scheduler

import (
	"container/heap"
	"sync"
)

type FIFOQueue struct {
	tasks []Task
	mutex sync.Mutex
}

func NewFIFOQueue() *FIFOQueue {
	return &FIFOQueue{
		tasks: make([]Task, 0),
	}
}

func (q *FIFOQueue) Push(task Task) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	q.tasks = append(q.tasks, task)
}

func (q *FIFOQueue) Pop() (Task, bool) {
	q.mutex.Lock()
	defer q.mutex.Unlock()

	if len(q.tasks) == 0 {
		return Task{}, false
	}

	task := q.tasks[0]
	q.tasks = q.tasks[1:]
	return task, true
}

func (q *FIFOQueue) Len() int {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	return len(q.tasks)
}

func (q *FIFOQueue) Empty() bool {
	return q.Len() == 0
}

type PriorityQueue struct {
	tasks []Task
	mutex sync.Mutex
}

func NewPriorityQueue() *PriorityQueue {
	pq := &PriorityQueue{
		tasks: make([]Task, 0),
	}
	heap.Init(pq)
	return pq
}

func (pq *PriorityQueue) Len() int {
	return len(pq.tasks)
}

func (pq *PriorityQueue) Less(i, j int) bool {
	return pq.tasks[i].Priority < pq.tasks[j].Priority
}

func (pq *PriorityQueue) Swap(i, j int) {
	pq.tasks[i], pq.tasks[j] = pq.tasks[j], pq.tasks[i]
}

func (pq *PriorityQueue) Push(x interface{}) {
	pq.mutex.Lock()
	defer pq.mutex.Unlock()
	pq.tasks = append(pq.tasks, x.(Task))
}

func (pq *PriorityQueue) Pop() interface{} {
	pq.mutex.Lock()
	defer pq.mutex.Unlock()

	old := pq.tasks
	n := len(old)
	if n == 0 {
		return Task{}
	}

	task := old[n-1]
	pq.tasks = old[0 : n-1]
	return task
}

func (pq *PriorityQueue) PushTask(task Task) {
	heap.Push(pq, task)
}

func (pq *PriorityQueue) PopTask() (Task, bool) {
	if pq.Len() == 0 {
		return Task{}, false
	}

	task := heap.Pop(pq).(Task)
	return task, true
}

func (pq *PriorityQueue) Empty() bool {
	return pq.Len() == 0
}

type WorkStealingQueue struct {
	tasks []Task
	mutex sync.Mutex
}

func NewWorkStealingQueue() *WorkStealingQueue {
	return &WorkStealingQueue{
		tasks: make([]Task, 0),
	}
}

func (wsq *WorkStealingQueue) Push(task Task) {
	wsq.mutex.Lock()
	defer wsq.mutex.Unlock()
	wsq.tasks = append(wsq.tasks, task)
}

func (wsq *WorkStealingQueue) Pop() (Task, bool) {
	wsq.mutex.Lock()
	defer wsq.mutex.Unlock()

	if len(wsq.tasks) == 0 {
		return Task{}, false
	}

	task := wsq.tasks[len(wsq.tasks)-1]
	wsq.tasks = wsq.tasks[:len(wsq.tasks)-1]
	return task, true
}

func (wsq *WorkStealingQueue) Steal() (Task, bool) {
	wsq.mutex.Lock()
	defer wsq.mutex.Unlock()

	if len(wsq.tasks) == 0 {
		return Task{}, false
	}

	task := wsq.tasks[0]
	wsq.tasks = wsq.tasks[1:]
	return task, true
}

func (wsq *WorkStealingQueue) Len() int {
	wsq.mutex.Lock()
	defer wsq.mutex.Unlock()
	return len(wsq.tasks)
}

func (wsq *WorkStealingQueue) Empty() bool {
	return wsq.Len() == 0
}

type LIFOQueue struct {
	tasks []Task
	mutex sync.Mutex
}

func NewLIFOQueue() *LIFOQueue {
	return &LIFOQueue{
		tasks: make([]Task, 0),
	}
}

func (lq *LIFOQueue) Push(task Task) {
	lq.mutex.Lock()
	defer lq.mutex.Unlock()
	lq.tasks = append(lq.tasks, task)
}

func (lq *LIFOQueue) Pop() (Task, bool) {
	lq.mutex.Lock()
	defer lq.mutex.Unlock()

	if len(lq.tasks) == 0 {
		return Task{}, false
	}

	task := lq.tasks[len(lq.tasks)-1]
	lq.tasks = lq.tasks[:len(lq.tasks)-1]
	return task, true
}

func (lq *LIFOQueue) Len() int {
	lq.mutex.Lock()
	defer lq.mutex.Unlock()
	return len(lq.tasks)
}

func (lq *LIFOQueue) Empty() bool {
	return lq.Len() == 0
}

type PriorityQueueWrapper struct {
	*PriorityQueue
}

func (pqw *PriorityQueueWrapper) Push(task Task) {
	pqw.PushTask(task)
}

func (pqw *PriorityQueueWrapper) Pop() (Task, bool) {
	return pqw.PopTask()
}
