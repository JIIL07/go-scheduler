package scheduler

import (
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type TaskCompletionChecker interface {
	IsAllTasksCompleted() bool
	OnTaskCompleted()
}

type WorkerPool struct {
	workers           []*Worker
	config            Config
	stats             Stats
	mutex             sync.RWMutex
	done              chan bool
	running           int32
	completionChecker TaskCompletionChecker
	taskCompleted     chan bool
}

func NewWorkerPool(config Config, checker TaskCompletionChecker) *WorkerPool {
	wp := &WorkerPool{
		workers:           make([]*Worker, config.Workers),
		config:            config,
		done:              make(chan bool),
		completionChecker: checker,
		taskCompleted:     make(chan bool, 1000),
	}

	for i := 0; i < config.Workers; i++ {
		wp.workers[i] = &Worker{
			ID:         i,
			TaskQueue:  make(chan Task, config.QueueSize),
			LocalQueue: make([]Task, 0),
			Stats: WorkerStats{
				LastActivity: time.Now(),
			},
		}
	}

	wp.setupStealTargets()
	return wp
}

func (wp *WorkerPool) setupStealTargets() {
	for i, worker := range wp.workers {
		worker.StealTargets = make([]*Worker, 0, wp.config.Workers-1)
		for j, other := range wp.workers {
			if i != j {
				worker.StealTargets = append(worker.StealTargets, other)
			}
		}
	}
}

func (wp *WorkerPool) Start() {
	atomic.StoreInt32(&wp.running, 1)

	for _, worker := range wp.workers {
		go wp.runWorker(worker)
	}
}

func (wp *WorkerPool) Stop() {
	if atomic.CompareAndSwapInt32(&wp.running, 1, 0) {
		close(wp.done)
	}
}

func (wp *WorkerPool) runWorker(worker *Worker) {
	for atomic.LoadInt32(&wp.running) == 1 {
		select {
		case <-wp.done:
			return
		default:
			task, found := wp.getNextTask(worker)
			if found {
				wp.executeTask(worker, task)
			} else {
				time.Sleep(time.Microsecond)
			}
		}
	}
}

func (wp *WorkerPool) executeTask(worker *Worker, task Task) {
	start := time.Now()

	worker.Mutex.Lock()
	worker.Stats.TasksProcessed++
	worker.Stats.LastActivity = time.Now()
	worker.Mutex.Unlock()

	atomic.AddInt32(&wp.stats.TasksRunning, 1)

	task.Function()

	atomic.AddInt32(&wp.stats.TasksRunning, -1)
	atomic.AddInt32(&wp.stats.TasksCompleted, 1)

	duration := time.Since(start)

	worker.Mutex.Lock()
	worker.Stats.TotalTime += duration
	worker.Mutex.Unlock()

	wp.mutex.Lock()
	wp.stats.TotalTime += duration
	wp.mutex.Unlock()

	if wp.completionChecker != nil {
		wp.completionChecker.OnTaskCompleted()
	}

	select {
	case wp.taskCompleted <- true:
	default:
	}
}

func (wp *WorkerPool) getNextTask(worker *Worker) (Task, bool) {
	worker.Mutex.Lock()
	if len(worker.LocalQueue) > 0 {
		task := worker.LocalQueue[len(worker.LocalQueue)-1]
		worker.LocalQueue = worker.LocalQueue[:len(worker.LocalQueue)-1]
		worker.Mutex.Unlock()
		return task, true
	}
	worker.Mutex.Unlock()

	select {
	case task := <-worker.TaskQueue:
		return task, true
	default:
	}

	return wp.tryStealWork(worker)
}

func (wp *WorkerPool) tryStealWork(worker *Worker) (Task, bool) {
	rand.Shuffle(len(worker.StealTargets), func(i, j int) {
		worker.StealTargets[i], worker.StealTargets[j] = worker.StealTargets[j], worker.StealTargets[i]
	})

	for _, target := range worker.StealTargets {
		target.Mutex.Lock()
		if len(target.LocalQueue) > 1 {
			task := target.LocalQueue[0]
			target.LocalQueue = target.LocalQueue[1:]

			target.Stats.TasksGiven++
			target.Mutex.Unlock()

			worker.Mutex.Lock()
			worker.Stats.TasksStolen++
			worker.Mutex.Unlock()

			return task, true
		}
		target.Mutex.Unlock()
	}
	return Task{}, false
}

func (wp *WorkerPool) ScheduleTask(task Task) error {
	if atomic.LoadInt32(&wp.running) == 0 {
		return ErrSchedulerStopped
	}

	workerID := wp.selectWorker()
	worker := wp.workers[workerID]

	worker.Mutex.Lock()
	if len(worker.LocalQueue) < wp.config.QueueSize/2 {
		worker.LocalQueue = append(worker.LocalQueue, task)
		worker.Mutex.Unlock()
		atomic.AddInt32(&wp.stats.TasksScheduled, 1)
		return nil
	}
	worker.Mutex.Unlock()

	select {
	case worker.TaskQueue <- task:
		atomic.AddInt32(&wp.stats.TasksScheduled, 1)
		return nil
	default:
		return ErrQueueFull
	}
}

func (wp *WorkerPool) selectWorker() int {
	switch wp.config.Mode {
	case "roundrobin":
		return wp.roundRobinSelect()
	case "random":
		return wp.randomSelect()
	case "leastbusy":
		return wp.leastBusySelect()
	default:
		return wp.randomSelect()
	}
}

func (wp *WorkerPool) roundRobinSelect() int {
	wp.mutex.RLock()
	defer wp.mutex.RUnlock()

	selected := wp.stats.TasksScheduled % int32(wp.config.Workers)
	return int(selected)
}

func (wp *WorkerPool) randomSelect() int {
	return rand.Intn(wp.config.Workers)
}

func (wp *WorkerPool) leastBusySelect() int {
	leastBusy := 0
	minTasks := len(wp.workers[0].TaskQueue)

	for i, worker := range wp.workers {
		if len(worker.TaskQueue) < minTasks {
			minTasks = len(worker.TaskQueue)
			leastBusy = i
		}
	}

	return leastBusy
}

func (wp *WorkerPool) GetStats() Stats {
	wp.mutex.RLock()
	defer wp.mutex.RUnlock()

	stats := wp.stats
	stats.TasksScheduled = atomic.LoadInt32(&wp.stats.TasksScheduled)
	stats.TasksCompleted = atomic.LoadInt32(&wp.stats.TasksCompleted)
	stats.TasksRunning = atomic.LoadInt32(&wp.stats.TasksRunning)
	stats.WorkersActive = 0

	for _, worker := range wp.workers {
		if len(worker.TaskQueue) > 0 || time.Since(worker.Stats.LastActivity) < time.Second {
			stats.WorkersActive++
		}
	}

	if stats.TasksCompleted > 0 {
		stats.AverageTime = time.Duration(int64(stats.TotalTime) / int64(stats.TasksCompleted))
	}

	return stats
}

func (wp *WorkerPool) GetWorkerStats() []WorkerStats {
	stats := make([]WorkerStats, len(wp.workers))

	for i, worker := range wp.workers {
		worker.Mutex.RLock()
		stats[i] = worker.Stats
		worker.Mutex.RUnlock()
	}

	return stats
}

func (wp *WorkerPool) AllQueuesEmpty() bool {
	for _, worker := range wp.workers {
		if len(worker.TaskQueue) > 0 {
			return false
		}
		worker.Mutex.RLock()
		hasLocal := len(worker.LocalQueue) > 0
		worker.Mutex.RUnlock()
		if hasLocal {
			return false
		}
	}
	return true
}

func (wp *WorkerPool) GetTaskCompletedChannel() <-chan bool {
	return wp.taskCompleted
}

func (wp *WorkerPool) AllTasksCompleted() bool {
	return atomic.LoadInt32(&wp.stats.TasksScheduled) == atomic.LoadInt32(&wp.stats.TasksCompleted)
}
