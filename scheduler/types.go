package scheduler

import (
	"sync"
	"time"
)

type Task struct {
	ID       int
	Function func()
	Priority int
	Created  time.Time
}

type Config struct {
	Workers   int
	QueueSize int
	Mode      string
	TimeSlice time.Duration
	Visualize bool
}

type Scheduler interface {
	Schedule(task func(), id int, priority ...int) error
	Run() error
	Stop()
	Stats() Stats
}

type Stats struct {
	TasksScheduled int32
	TasksCompleted int32
	TasksRunning   int32
	WorkersActive  int
	TotalTime      time.Duration
	AverageTime    time.Duration
}

type Worker struct {
	ID           int
	TaskQueue    chan Task
	LocalQueue   []Task
	Stats        WorkerStats
	Mutex        sync.RWMutex
	StealTargets []*Worker
}

type WorkerStats struct {
	TasksProcessed int
	TasksStolen    int
	TasksGiven     int
	TotalTime      time.Duration
	LastActivity   time.Time
}

type Queue interface {
	Push(task Task)
	Pop() (Task, bool)
	Len() int
	Empty() bool
}
