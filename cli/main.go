package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go-scheduler/scheduler"
)

func main() {
	var (
		tasks     = flag.Int("tasks", 100, "Number of tasks to schedule")
		workers   = flag.Int("workers", 4, "Number of worker goroutines")
		mode      = flag.String("mode", "fifo", "Scheduler mode: fifo, priority, workstealing")
		visualize = flag.Bool("visualize", false, "Enable real-time visualization")
		queueSize = flag.Int("queue", 1000, "Queue size per worker")
		timeSlice = flag.Duration("timeslice", 10*time.Millisecond, "Time slice for tasks")
	)
	flag.Parse()

	config := scheduler.Config{
		Workers:   *workers,
		QueueSize: *queueSize,
		Mode:      *mode,
		TimeSlice: *timeSlice,
		Visualize: *visualize,
	}

	s := scheduler.New(config)

	if *visualize {
		go runVisualization(s)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("\nShutting down scheduler...")
		s.Stop()
		os.Exit(0)
	}()

	fmt.Printf("Starting go-scheduler with %d workers in %s mode\n", *workers, *mode)
	fmt.Printf("Scheduling %d tasks...\n", *tasks)

	start := time.Now()

	if err := s.Run(); err != nil {
		log.Fatalf("Failed to run scheduler: %v", err)
	}

	for i := 0; i < *tasks; i++ {
		taskID := i
		priority := rand.Intn(5) + 1

		s.Schedule(func() {
			workDuration := time.Duration(rand.Intn(50)) * time.Millisecond
			time.Sleep(workDuration)

			if *visualize {
				fmt.Printf("Task %d completed by worker (priority: %d, duration: %v)\n",
					taskID, priority, workDuration)
			}
		}, taskID, priority)
	}

	s.WaitForCompletion()

	duration := time.Since(start)
	stats := s.Stats()

	fmt.Printf("\n=== Scheduler Statistics ===\n")
	fmt.Printf("Total time: %v\n", duration)
	fmt.Printf("Tasks scheduled: %d\n", stats.TasksScheduled)
	fmt.Printf("Tasks completed: %d\n", stats.TasksCompleted)
	fmt.Printf("Workers active: %d\n", stats.WorkersActive)
	fmt.Printf("Average task time: %v\n", stats.AverageTime)
	fmt.Printf("Throughput: %.2f tasks/second\n", float64(stats.TasksCompleted)/duration.Seconds())
}

func runVisualization(s *scheduler.BaseScheduler) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if !s.IsRunning() {
				return
			}

			stats := s.Stats()
			clearScreen()

			fmt.Printf("=== Go-Scheduler Live View ===\n")
			fmt.Printf("Mode: %s | Workers: %d | Tasks: %d/%d\n",
				s.GetConfig().Mode, stats.WorkersActive, stats.TasksCompleted, stats.TasksScheduled)

			progress := float64(stats.TasksCompleted) / float64(stats.TasksScheduled) * 100
			fmt.Printf("Progress: [")
			for i := 0; i < 50; i++ {
				if float64(i) < progress/2 {
					fmt.Printf("█")
				} else {
					fmt.Printf("░")
				}
			}
			fmt.Printf("] %.1f%%\n", progress)

			fmt.Printf("Throughput: %.1f tasks/sec\n", float64(stats.TasksCompleted)/time.Since(time.Now()).Seconds())
		}
	}
}

func clearScreen() {
	fmt.Print("\033[2J\033[H")
}
