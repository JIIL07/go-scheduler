package scheduler

import (
	"sync/atomic"
	"unsafe"
)

type LockFreeNode struct {
	task Task
	next unsafe.Pointer
}

type LockFreeQueue struct {
	head unsafe.Pointer
	tail unsafe.Pointer
	size int64
}

func NewLockFreeQueue() *LockFreeQueue {
	node := &LockFreeNode{}
	q := &LockFreeQueue{
		head: unsafe.Pointer(node),
		tail: unsafe.Pointer(node),
	}
	return q
}

func (q *LockFreeQueue) Push(task Task) {
	newNode := &LockFreeNode{task: task}

	for {
		tail := (*LockFreeNode)(atomic.LoadPointer(&q.tail))
		next := (*LockFreeNode)(atomic.LoadPointer(&tail.next))

		if tail == (*LockFreeNode)(atomic.LoadPointer(&q.tail)) {
			if next == nil {
				if atomic.CompareAndSwapPointer(&tail.next, unsafe.Pointer(next), unsafe.Pointer(newNode)) {
					break
				}
			} else {
				atomic.CompareAndSwapPointer(&q.tail, unsafe.Pointer(tail), unsafe.Pointer(next))
			}
		}
	}

	atomic.CompareAndSwapPointer(&q.tail, unsafe.Pointer((*LockFreeNode)(atomic.LoadPointer(&q.tail))), unsafe.Pointer(newNode))
	atomic.AddInt64(&q.size, 1)
}

func (q *LockFreeQueue) Pop() (Task, bool) {
	for {
		head := (*LockFreeNode)(atomic.LoadPointer(&q.head))
		tail := (*LockFreeNode)(atomic.LoadPointer(&q.tail))
		next := (*LockFreeNode)(atomic.LoadPointer(&head.next))

		if head == (*LockFreeNode)(atomic.LoadPointer(&q.head)) {
			if head == tail {
				if next == nil {
					return Task{}, false
				}
				atomic.CompareAndSwapPointer(&q.tail, unsafe.Pointer(tail), unsafe.Pointer(next))
			} else {
				if next == nil {
					continue
				}

				task := next.task
				if atomic.CompareAndSwapPointer(&q.head, unsafe.Pointer(head), unsafe.Pointer(next)) {
					atomic.AddInt64(&q.size, -1)
					return task, true
				}
			}
		}
	}
}

func (q *LockFreeQueue) Len() int {
	return int(atomic.LoadInt64(&q.size))
}

func (q *LockFreeQueue) Empty() bool {
	return q.Len() == 0
}

type LockFreeStack struct {
	head unsafe.Pointer
	size int64
}

func NewLockFreeStack() *LockFreeStack {
	return &LockFreeStack{}
}

func (s *LockFreeStack) Push(task Task) {
	newNode := &LockFreeNode{task: task}

	for {
		head := atomic.LoadPointer(&s.head)
		newNode.next = head
		if atomic.CompareAndSwapPointer(&s.head, head, unsafe.Pointer(newNode)) {
			atomic.AddInt64(&s.size, 1)
			break
		}
	}
}

func (s *LockFreeStack) Pop() (Task, bool) {
	for {
		head := (*LockFreeNode)(atomic.LoadPointer(&s.head))
		if head == nil {
			return Task{}, false
		}

		next := (*LockFreeNode)(atomic.LoadPointer(&head.next))
		if atomic.CompareAndSwapPointer(&s.head, unsafe.Pointer(head), unsafe.Pointer(next)) {
			atomic.AddInt64(&s.size, -1)
			return head.task, true
		}
	}
}

func (s *LockFreeStack) Len() int {
	return int(atomic.LoadInt64(&s.size))
}

func (s *LockFreeStack) Empty() bool {
	return s.Len() == 0
}
