package scheduler

import (
	"sync"
	"sync/atomic"
	"time"
)

type BaseScheduler struct {
	config     Config
	workerPool *WorkerPool
	queue      Queue
	stats      Stats
	mutex      sync.RWMutex
	running    int32
	startTime  time.Time
}

func New(config Config) *BaseScheduler {
	if config.Workers <= 0 {
		config.Workers = 4
	}
	if config.QueueSize <= 0 {
		config.QueueSize = 1000
	}
	if config.Mode == "" {
		config.Mode = "fifo"
	}
	if config.TimeSlice == 0 {
		config.TimeSlice = 10 * time.Millisecond
	}

	bs := &BaseScheduler{
		config:    config,
		startTime: time.Now(),
	}

	bs.workerPool = NewWorkerPool(config, bs)

	bs.setupQueue()
	return bs
}

func (bs *BaseScheduler) setupQueue() {
	switch bs.config.Mode {
	case "priority":
		bs.queue = &PriorityQueueWrapper{NewPriorityQueue()}
	case "workstealing":
		bs.queue = NewWorkStealingQueue()
	case "lifo":
		bs.queue = NewLIFOQueue()
	case "lockfree-fifo":
		bs.queue = NewLockFreeQueue()
	case "lockfree-lifo":
		bs.queue = NewLockFreeStack()
	default:
		bs.queue = NewFIFOQueue()
	}
}

func (bs *BaseScheduler) Schedule(task func(), id int, priority ...int) error {
	if atomic.LoadInt32(&bs.running) == 0 {
		return ErrSchedulerStopped
	}

	prio := 5
	if len(priority) > 0 {
		prio = priority[0]
	}

	taskObj := Task{
		ID:       id,
		Function: task,
		Priority: prio,
		Created:  time.Now(),
	}

	if bs.config.Mode == "workstealing" {
		return bs.workerPool.ScheduleTask(taskObj)
	}

	bs.queue.Push(taskObj)
	atomic.AddInt32(&bs.stats.TasksScheduled, 1)

	return nil
}

func (bs *BaseScheduler) Run() error {
	if !atomic.CompareAndSwapInt32(&bs.running, 0, 1) {
		return ErrSchedulerStopped
	}

	bs.startTime = time.Now()
	bs.workerPool.Start()

	if bs.config.Mode == "workstealing" {
		go bs.runWorkStealing()
	} else {
		go bs.runQueueBased()
	}

	return nil
}

func (bs *BaseScheduler) runQueueBased() {
	var wg sync.WaitGroup

	for i := 0; i < bs.config.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bs.runQueueWorker()
		}()
	}

	wg.Wait()
}

func (bs *BaseScheduler) runQueueWorker() {
	for atomic.LoadInt32(&bs.running) == 1 {
		if task, ok := bs.queue.Pop(); ok {
			bs.executeTask(task)
		} else {
			if bs.queue.Empty() && atomic.LoadInt32(&bs.stats.TasksScheduled) == atomic.LoadInt32(&bs.stats.TasksCompleted) {
				break
			}
			time.Sleep(time.Microsecond)
		}
	}
}

func (bs *BaseScheduler) runWorkStealing() {
	taskCompleted := bs.workerPool.GetTaskCompletedChannel()

	for atomic.LoadInt32(&bs.running) == 1 {
		select {
		case <-taskCompleted:
		case <-time.After(10 * time.Millisecond):
		}

		if bs.workerPool.AllTasksCompleted() && bs.workerPool.AllQueuesEmpty() {
			bs.workerPool.Stop()
			return
		}
	}
}

func (bs *BaseScheduler) executeTask(task Task) {
	start := time.Now()

	atomic.AddInt32(&bs.stats.TasksRunning, 1)

	task.Function()

	atomic.AddInt32(&bs.stats.TasksRunning, -1)
	atomic.AddInt32(&bs.stats.TasksCompleted, 1)

	duration := time.Since(start)

	bs.mutex.Lock()
	bs.stats.TotalTime += duration
	bs.mutex.Unlock()
}

func (bs *BaseScheduler) Stop() {
	atomic.StoreInt32(&bs.running, 0)
	bs.workerPool.Stop()
}

func (bs *BaseScheduler) Stats() Stats {
	if bs.config.Mode == "workstealing" {
		return bs.workerPool.GetStats()
	}

	bs.mutex.RLock()
	defer bs.mutex.RUnlock()

	stats := bs.stats
	stats.WorkersActive = bs.config.Workers

	if stats.TasksCompleted > 0 {
		stats.AverageTime = time.Duration(int64(stats.TotalTime) / int64(stats.TasksCompleted))
	}

	return stats
}

func (bs *BaseScheduler) IsRunning() bool {
	return atomic.LoadInt32(&bs.running) == 1
}

func (bs *BaseScheduler) WaitForCompletion() {
	for bs.IsRunning() {
		if bs.config.Mode == "workstealing" {
			if bs.workerPool.AllTasksCompleted() && bs.workerPool.AllQueuesEmpty() {
				break
			}
		} else {
			if bs.queue.Len() == 0 && atomic.LoadInt32(&bs.stats.TasksScheduled) == atomic.LoadInt32(&bs.stats.TasksCompleted) {
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
}

func (bs *BaseScheduler) GetConfig() Config {
	return bs.config
}

func (bs *BaseScheduler) IsAllTasksCompleted() bool {
	return atomic.LoadInt32(&bs.stats.TasksScheduled) == atomic.LoadInt32(&bs.stats.TasksCompleted)
}

func (bs *BaseScheduler) OnTaskCompleted() {
	atomic.AddInt32(&bs.stats.TasksCompleted, 1)
}
