package tests

import (
	"testing"
	"time"

	"go-scheduler/scheduler"
)

func TestSerializableTask(t *testing.T) {
	params := map[string]interface{}{
		"duration": float64(100),
		"message":  "test task",
	}
	
	serTask, err := scheduler.SerializeTask(nil, "sleep", params, 1, 5, "test-node")
	if err != nil {
		t.Fatalf("Failed to serialize task: %v", err)
	}
	
	if serTask.ID != 1 {
		t.Errorf("Expected task ID 1, got %d", serTask.ID)
	}
	
	if serTask.TaskType != "sleep" {
		t.Errorf("Expected task type 'sleep', got %s", serTask.TaskType)
	}
	
	taskFunc, err := serTask.Deserialize()
	if err != nil {
		t.Fatalf("Failed to deserialize task: %v", err)
	}
	
	if taskFunc == nil {
		t.Error("Deserialized task function is nil")
	}
}

func TestTaskRegistry(t *testing.T) {
	registry := &scheduler.TaskRegistry{}
	registry = scheduler.GlobalTaskRegistry
	
	params := map[string]interface{}{
		"message": "Hello, World!",
	}
	
	taskFunc, err := registry.CreateTask("print", params)
	if err != nil {
		t.Fatalf("Failed to create task: %v", err)
	}
	
	if taskFunc == nil {
		t.Error("Created task function is nil")
	}
}

func TestEnhancedDistributedScheduler(t *testing.T) {
	config := scheduler.Config{
		Workers:   2,
		QueueSize: 50,
		Mode:      "fifo",
	}
	
	eds := scheduler.NewDistributedScheduler(config, "test-node", "localhost:19001")
	
	if err := eds.Start(); err != nil {
		t.Fatalf("Failed to start enhanced distributed scheduler: %v", err)
	}
	
	time.Sleep(100 * time.Millisecond)
	
	metrics := eds.GetMetrics()
	if metrics == nil {
		t.Error("Metrics should not be nil")
	}
	
	eds.Stop()
}

func TestLoadBalancer(t *testing.T) {
	lb := scheduler.NewLoadBalancer(scheduler.StrategyLeastLoaded)
	
	peers := map[string]*scheduler.NodeInfo{
		"node1": {
			ID:     "node1",
			Load:   0.3,
			Status: scheduler.NodeStatusActive,
		},
		"node2": {
			ID:     "node2", 
			Load:   0.7,
			Status: scheduler.NodeStatusActive,
		},
		"node3": {
			ID:     "node3",
			Load:   0.1,
			Status: scheduler.NodeStatusActive,
		},
	}
	
	selected := lb.SelectNode(peers, "current")
	if selected != "node3" {
		t.Errorf("Expected node3 (lowest load), got %s", selected)
	}
}

func TestFaultDetector(t *testing.T) {
	fd := scheduler.NewFaultDetector()
	
	if fd == nil {
		t.Error("Fault detector should not be nil")
	}
}

func TestDistributedMetrics(t *testing.T) {
	metrics := scheduler.NewDistributedMetrics()
	
	if metrics == nil {
		t.Error("Distributed metrics should not be nil")
	}
	
	if metrics.TasksDistributed != 0 {
		t.Error("Initial tasks distributed should be 0")
	}
}

func TestTaskSerialization(t *testing.T) {
	params := map[string]interface{}{
		"iterations": float64(1000),
	}
	
	serTask, err := scheduler.SerializeTask(nil, "compute", params, 42, 3, "origin-node")
	if err != nil {
		t.Fatalf("Failed to serialize task: %v", err)
	}
	
	jsonData, err := serTask.ToJSON()
	if err != nil {
		t.Fatalf("Failed to convert to JSON: %v", err)
	}
	
	deserTask, err := scheduler.SerializableTaskFromJSON(jsonData)
	if err != nil {
		t.Fatalf("Failed to deserialize from JSON: %v", err)
	}
	
	if deserTask.ID != serTask.ID {
		t.Errorf("Expected ID %d, got %d", serTask.ID, deserTask.ID)
	}
	
	if deserTask.TaskType != serTask.TaskType {
		t.Errorf("Expected task type %s, got %s", serTask.TaskType, deserTask.TaskType)
	}
}
