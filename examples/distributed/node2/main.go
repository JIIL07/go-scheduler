package main

import (
	"fmt"
	"log"
	"time"

	"go-scheduler/scheduler"
)

func main() {
	config := scheduler.Config{
		Workers:   4,
		QueueSize: 150,
		Mode:      "workstealing",
	}

	ds := scheduler.NewDistributedScheduler(config, "node-2", "localhost:9002")

	fmt.Println("Starting Distributed Node 2 (localhost:9002)")
	if err := ds.Start(); err != nil {
		log.Fatal(err)
	}

	time.Sleep(1 * time.Second)
	fmt.Println("Joining cluster...")

	err := ds.JoinCluster([]string{"localhost:9001"})
	if err != nil {
		log.Printf("Error joining cluster: %v", err)
	}

	fmt.Println("Node 2 joined cluster. Processing tasks...")

	for i := 0; i < 30; i++ {
		time.Sleep(1 * time.Second)

		metrics := ds.GetMetrics()
		if i%5 == 0 {
			fmt.Printf("[Node-2] Tasks received: %d, completed: %d, cluster size: %d\n",
				metrics.TasksReceived, metrics.TasksCompleted, metrics.ClusterSize)
		}

		if i >= 25 {
			break
		}
	}

	metrics := ds.GetMetrics()
	fmt.Printf("\nNode 2 Final Metrics:\n")
	fmt.Printf("Tasks received: %d\n", metrics.TasksReceived)
	fmt.Printf("Tasks completed: %d\n", metrics.TasksCompleted)
	fmt.Printf("Tasks failed: %d\n", metrics.TasksFailed)
	fmt.Printf("Node failures detected: %d\n", metrics.NodeFailures)

	ds.Stop()
}
