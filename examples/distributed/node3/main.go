package main

import (
	"fmt"
	"log"
	"time"

	"go-scheduler/scheduler"
)

func main() {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 80,
		Mode:      "priority",
	}

	ds := scheduler.NewDistributedScheduler(config, "node-3", "localhost:9003")

	fmt.Println("Starting Distributed Node 3 (localhost:9003)")
	if err := ds.Start(); err != nil {
		log.Fatal(err)
	}

	time.Sleep(2 * time.Second)
	fmt.Println("Joining cluster...")

	err := ds.JoinCluster([]string{"localhost:9001", "localhost:9002"})
	if err != nil {
		log.Printf("Error joining cluster: %v", err)
	}

	fmt.Println("Node 3 joined cluster. Monitoring cluster...")

	for i := 0; i < 25; i++ {
		time.Sleep(1 * time.Second)

		metrics := ds.GetMetrics()
		if i%3 == 0 {
			fmt.Printf("[Node-3] Cluster: %d nodes, Tasks: %d received, %d completed\n",
				metrics.ClusterSize, metrics.TasksReceived, metrics.TasksCompleted)
		}
	}

	metrics := ds.GetMetrics()
	fmt.Printf("\nNode 3 Final Metrics:\n")
	fmt.Printf("Final cluster size: %d\n", metrics.ClusterSize)
	fmt.Printf("Tasks processed: %d\n", metrics.TasksReceived)
	fmt.Printf("Network events: %d load balance events\n", metrics.LoadBalanceEvents)

	ds.Stop()
}
