package main

import (
	"fmt"
	"log"
	"time"

	"go-scheduler/scheduler"
)

func main() {
	config := scheduler.Config{
		Workers:   3,
		QueueSize: 100,
		Mode:      "fifo",
	}

	ds := scheduler.NewDistributedScheduler(config, "node-1", "localhost:9001")

	fmt.Println("Starting Distributed Node 1 (localhost:9001)")
	if err := ds.Start(); err != nil {
		log.Fatal(err)
	}

	time.Sleep(8 * time.Second)

	fmt.Println("Node 1 is ready. Scheduling serializable tasks...")

	for i := 0; i < 15; i++ {
		taskID := i

		var taskType string
		var params map[string]interface{}

		switch i % 3 {
		case 0:
			taskType = "sleep"
			params = map[string]interface{}{
				"duration": float64(100 + (i * 50)),
				"message":  fmt.Sprintf("Sleep task %d from node-1", taskID),
			}
		case 1:
			taskType = "compute"
			params = map[string]interface{}{
				"iterations": float64(1000 * (i + 1)),
			}
		case 2:
			taskType = "print"
			params = map[string]interface{}{
				"message": fmt.Sprintf("Print task %d from node-1", taskID),
			}
		}

		err := ds.ScheduleSerializableTask(taskType, params, taskID, 1)
		if err != nil {
			log.Printf("Error scheduling task %d: %v", taskID, err)
		} else {
			fmt.Printf("Scheduled %s task %d\n", taskType, taskID)
		}

		time.Sleep(200 * time.Millisecond)
	}

	time.Sleep(10 * time.Second)

	metrics := ds.GetMetrics()
	fmt.Printf("\nNode 1 Metrics:\n")
	fmt.Printf("Tasks distributed: %d\n", metrics.TasksDistributed)
	fmt.Printf("Tasks received: %d\n", metrics.TasksReceived)
	fmt.Printf("Tasks completed: %d\n", metrics.TasksCompleted)
	fmt.Printf("Cluster size: %d\n", metrics.ClusterSize)
	fmt.Printf("Leader elections: %d\n", metrics.LeaderElections)

	ds.Stop()
}
