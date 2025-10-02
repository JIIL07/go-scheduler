package scheduler

import (
	"encoding/json"
	"fmt"
	"time"
)

type SerializableTask struct {
	ID         int                    `json:"id"`
	Priority   int                    `json:"priority"`
	Created    time.Time              `json:"created"`
	TaskType   string                 `json:"task_type"`
	Parameters map[string]interface{} `json:"parameters"`
	OriginNode string                 `json:"origin_node"`
	Timestamp  time.Time              `json:"timestamp"`
}

type TaskRegistry struct {
	tasks map[string]TaskFactory
}

type TaskFactory func(params map[string]interface{}) func()

var GlobalTaskRegistry = &TaskRegistry{
	tasks: make(map[string]TaskFactory),
}

func RegisterTask(taskType string, factory TaskFactory) {
	GlobalTaskRegistry.tasks[taskType] = factory
}

func (tr *TaskRegistry) CreateTask(taskType string, params map[string]interface{}) (func(), error) {
	factory, exists := tr.tasks[taskType]
	if !exists {
		return nil, fmt.Errorf("unknown task type: %s", taskType)
	}
	return factory(params), nil
}

func SerializeTask(task func(), taskType string, params map[string]interface{}, id int, priority int, originNode string) (*SerializableTask, error) {
	return &SerializableTask{
		ID:         id,
		Priority:   priority,
		Created:    time.Now(),
		TaskType:   taskType,
		Parameters: params,
		OriginNode: originNode,
		Timestamp:  time.Now(),
	}, nil
}

func (st *SerializableTask) Deserialize() (func(), error) {
	return GlobalTaskRegistry.CreateTask(st.TaskType, st.Parameters)
}

func (st *SerializableTask) ToJSON() ([]byte, error) {
	return json.Marshal(st)
}

func SerializableTaskFromJSON(data []byte) (*SerializableTask, error) {
	var st SerializableTask
	err := json.Unmarshal(data, &st)
	return &st, err
}

type TaskResult struct {
	TaskID      int           `json:"task_id"`
	Success     bool          `json:"success"`
	Error       string        `json:"error,omitempty"`
	Duration    time.Duration `json:"duration"`
	NodeID      string        `json:"node_id"`
	CompletedAt time.Time     `json:"completed_at"`
	Result      interface{}   `json:"result,omitempty"`
}

func init() {
	RegisterTask("sleep", func(params map[string]interface{}) func() {
		duration := time.Duration(params["duration"].(float64)) * time.Millisecond
		message := ""
		if msg, ok := params["message"]; ok {
			message = msg.(string)
		}
		return func() {
			if message != "" {
				fmt.Printf("Task: %s\n", message)
			}
			time.Sleep(duration)
		}
	})

	RegisterTask("compute", func(params map[string]interface{}) func() {
		iterations := int(params["iterations"].(float64))
		return func() {
			sum := 0
			for i := 0; i < iterations; i++ {
				sum += i
			}
			fmt.Printf("Computed sum: %d\n", sum)
		}
	})

	RegisterTask("print", func(params map[string]interface{}) func() {
		message := params["message"].(string)
		return func() {
			fmt.Println(message)
		}
	})
}
