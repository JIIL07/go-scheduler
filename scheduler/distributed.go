package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type DistributedScheduler struct {
	*BaseScheduler
	nodeID          string
	address         string
	peers           map[string]*NodeInfo
	peersMutex      sync.RWMutex
	gossipServer    *http.Server
	isLeader        int32
	leaderID        string
	taskQueue       chan *SerializableTask
	resultQueue     chan *TaskResult
	ctx             context.Context
	cancel          context.CancelFunc
	heartbeatTicker *time.Ticker
	discoveryTicker *time.Ticker
	taskRegistry    *TaskRegistry
	loadBalancer    *LoadBalancer
	faultDetector   *FaultDetector
	metrics         *DistributedMetrics
}

type NodeInfo struct {
	ID             string                 `json:"id"`
	Address        string                 `json:"address"`
	Load           float64                `json:"load"`
	LastSeen       time.Time              `json:"last_seen"`
	Status         NodeStatus             `json:"status"`
	Capabilities   map[string]interface{} `json:"capabilities"`
	TasksProcessed int64                  `json:"tasks_processed"`
	TasksCompleted int64                  `json:"tasks_completed"`
	AverageLatency time.Duration          `json:"average_latency"`
	Region         string                 `json:"region"`
	Version        string                 `json:"version"`
}

type NodeStatus string

const (
	NodeStatusActive      NodeStatus = "active"
	NodeStatusIdle        NodeStatus = "idle"
	NodeStatusBusy        NodeStatus = "busy"
	NodeStatusUnavailable NodeStatus = "unavailable"
	NodeStatusSuspected   NodeStatus = "suspected"
)

type LoadBalancer struct {
	strategy        LoadBalancingStrategy
	roundRobinIndex int
}

type LoadBalancingStrategy string

const (
	StrategyRoundRobin     LoadBalancingStrategy = "round_robin"
	StrategyLeastLoaded    LoadBalancingStrategy = "least_loaded"
	StrategyWeightedRound  LoadBalancingStrategy = "weighted_round"
	StrategyConsistentHash LoadBalancingStrategy = "consistent_hash"
	StrategyLatencyBased   LoadBalancingStrategy = "latency_based"
)

type FaultDetector struct {
	suspicionThreshold time.Duration
	failureThreshold   time.Duration
	checkInterval      time.Duration
	suspectedNodes     map[string]time.Time
}

type DistributedMetrics struct {
	TasksDistributed  int64         `json:"tasks_distributed"`
	TasksReceived     int64         `json:"tasks_received"`
	TasksCompleted    int64         `json:"tasks_completed"`
	TasksFailed       int64         `json:"tasks_failed"`
	NetworkLatency    time.Duration `json:"network_latency"`
	ClusterSize       int           `json:"cluster_size"`
	LeaderElections   int64         `json:"leader_elections"`
	NodeFailures      int64         `json:"node_failures"`
	LoadBalanceEvents int64         `json:"load_balance_events"`
	mutex             sync.RWMutex
}

func NewDistributedScheduler(config Config, nodeID, address string) *DistributedScheduler {
	ctx, cancel := context.WithCancel(context.Background())

	ds := &DistributedScheduler{
		BaseScheduler: New(config),
		nodeID:        nodeID,
		address:       address,
		peers:         make(map[string]*NodeInfo),
		taskQueue:     make(chan *SerializableTask, config.QueueSize*2),
		resultQueue:   make(chan *TaskResult, config.QueueSize),
		ctx:           ctx,
		cancel:        cancel,
		taskRegistry:  GlobalTaskRegistry,
		loadBalancer:  NewLoadBalancer(StrategyRoundRobin),
		faultDetector: NewFaultDetector(),
		metrics:       NewDistributedMetrics(),
	}

	ds.setupGossipServer()
	return ds
}

func NewLoadBalancer(strategy LoadBalancingStrategy) *LoadBalancer {
	return &LoadBalancer{
		strategy:        strategy,
		roundRobinIndex: -1,
	}
}

func NewFaultDetector() *FaultDetector {
	return &FaultDetector{
		suspicionThreshold: 30 * time.Second,
		failureThreshold:   60 * time.Second,
		checkInterval:      10 * time.Second,
		suspectedNodes:     make(map[string]time.Time),
	}
}

func NewDistributedMetrics() *DistributedMetrics {
	return &DistributedMetrics{}
}

func (ds *DistributedScheduler) setupGossipServer() {
	mux := http.NewServeMux()
	mux.HandleFunc("/gossip", ds.handleGossip)
	mux.HandleFunc("/task", ds.handleRemoteTask)
	mux.HandleFunc("/result", ds.handleTaskResult)
	mux.HandleFunc("/health", ds.handleHealth)
	mux.HandleFunc("/metrics", ds.handleMetrics)
	mux.HandleFunc("/peers", ds.handlePeers)
	mux.HandleFunc("/leader", ds.handleLeaderInfo)
	mux.HandleFunc("/discover", ds.handleNodeDiscovery)

	ds.gossipServer = &http.Server{
		Addr:    ds.address,
		Handler: mux,
	}
}

func (ds *DistributedScheduler) Start() error {
	go func() {
		if err := ds.BaseScheduler.Run(); err != nil {
			log.Printf("Base scheduler error: %v", err)
		}
	}()

	go ds.startGossipServer()
	go ds.startHeartbeat()
	go ds.startNodeDiscovery()
	go ds.startFaultDetection()
	go ds.processDistributedTasks()
	go ds.processTaskResults()
	go ds.startLeaderElection()

	return nil
}

func (ds *DistributedScheduler) startGossipServer() {
	log.Printf("Starting gossip server on %s", ds.address)
	if err := ds.gossipServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("Gossip server error: %v", err)
	}
}

func (ds *DistributedScheduler) startHeartbeat() {
	ds.heartbeatTicker = time.NewTicker(5 * time.Second)
	defer ds.heartbeatTicker.Stop()

	for {
		select {
		case <-ds.ctx.Done():
			return
		case <-ds.heartbeatTicker.C:
			ds.sendHeartbeat()
		}
	}
}

func (ds *DistributedScheduler) startNodeDiscovery() {
	ds.discoveryTicker = time.NewTicker(30 * time.Second)
	defer ds.discoveryTicker.Stop()

	for {
		select {
		case <-ds.ctx.Done():
			return
		case <-ds.discoveryTicker.C:
			ds.discoverNodes()
		}
	}
}

func (ds *DistributedScheduler) startFaultDetection() {
	ticker := time.NewTicker(ds.faultDetector.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ds.ctx.Done():
			return
		case <-ticker.C:
			ds.detectFailures()
		}
	}
}

func (ds *DistributedScheduler) sendHeartbeat() {
	ds.peersMutex.RLock()
	peers := make([]*NodeInfo, 0, len(ds.peers))
	for _, peer := range ds.peers {
		if peer.Status == NodeStatusActive {
			peers = append(peers, peer)
		}
	}
	ds.peersMutex.RUnlock()

	if len(peers) == 0 {
		return
	}

	nodeInfo := ds.getNodeInfo()
	msg := GossipMessage{
		Type:    "heartbeat",
		Payload: nodeInfo,
		From:    ds.nodeID,
	}

	for _, peer := range peers {
		go ds.sendGossipMessage(peer.Address, msg)
	}
}

func (ds *DistributedScheduler) discoverNodes() {
	broadcastAddr := "255.255.255.255:8080"

	msg := GossipMessage{
		Type: "discovery",
		Payload: map[string]interface{}{
			"node_id": ds.nodeID,
			"address": ds.address,
		},
		From: ds.nodeID,
	}

	ds.sendGossipMessage(broadcastAddr, msg)
}

func (ds *DistributedScheduler) detectFailures() {
	ds.peersMutex.Lock()
	defer ds.peersMutex.Unlock()

	now := time.Now()
	for nodeID, peer := range ds.peers {
		timeSinceLastSeen := now.Sub(peer.LastSeen)

		if timeSinceLastSeen > ds.faultDetector.failureThreshold {
			log.Printf("Node %s failed (last seen %v ago)", nodeID, timeSinceLastSeen)
			peer.Status = NodeStatusUnavailable
			ds.metrics.NodeFailures++

			if nodeID == ds.leaderID {
				ds.triggerLeaderElection()
			}
		} else if timeSinceLastSeen > ds.faultDetector.suspicionThreshold {
			if peer.Status != NodeStatusSuspected {
				log.Printf("Node %s suspected (last seen %v ago)", nodeID, timeSinceLastSeen)
				peer.Status = NodeStatusSuspected
			}
		}
	}
}

func (ds *DistributedScheduler) getNodeInfo() *NodeInfo {
	stats := ds.BaseScheduler.Stats()

	return &NodeInfo{
		ID:             ds.nodeID,
		Address:        ds.address,
		Load:           ds.calculateLoad(),
		LastSeen:       time.Now(),
		Status:         NodeStatusActive,
		TasksProcessed: int64(stats.TasksScheduled),
		TasksCompleted: int64(stats.TasksCompleted),
		AverageLatency: stats.AverageTime,
		Region:         "default",
		Version:        "1.0.0",
		Capabilities: map[string]interface{}{
			"max_workers":     ds.BaseScheduler.GetConfig().Workers,
			"queue_size":      ds.BaseScheduler.GetConfig().QueueSize,
			"supported_modes": []string{"fifo", "lifo", "priority", "workstealing", "lockfree-fifo", "lockfree-lifo"},
		},
	}
}

func (ds *DistributedScheduler) calculateLoad() float64 {
	stats := ds.BaseScheduler.Stats()
	config := ds.BaseScheduler.GetConfig()

	if stats.TasksScheduled == 0 {
		return 0.0
	}

	queueLoad := float64(len(ds.taskQueue)) / float64(config.QueueSize)
	runningLoad := float64(stats.TasksRunning) / float64(config.Workers)

	return (queueLoad + runningLoad) / 2.0
}

type GossipMessage struct {
	Type      string      `json:"type"`
	Payload   interface{} `json:"payload"`
	From      string      `json:"from"`
	Timestamp time.Time   `json:"timestamp"`
	MessageID string      `json:"message_id"`
}

func (ds *DistributedScheduler) handleGossip(w http.ResponseWriter, r *http.Request) {
	var msg GossipMessage
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	switch msg.Type {
	case "heartbeat":
		ds.handleHeartbeat(msg)
	case "discovery":
		ds.handleDiscovery(msg)
	case "leader_election":
		ds.handleLeaderElection(msg)
	case "load_update":
		ds.handleLoadUpdate(msg)
	}

	w.WriteHeader(http.StatusOK)
}

func (ds *DistributedScheduler) handleRemoteTask(w http.ResponseWriter, r *http.Request) {
	var task SerializableTask
	if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	select {
	case ds.taskQueue <- &task:
		atomic.AddInt64(&ds.metrics.TasksReceived, 1)
		w.WriteHeader(http.StatusAccepted)
	default:
		http.Error(w, "Queue full", http.StatusServiceUnavailable)
	}
}

func (ds *DistributedScheduler) handleTaskResult(w http.ResponseWriter, r *http.Request) {
	var result TaskResult
	if err := json.NewDecoder(r.Body).Decode(&result); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	select {
	case ds.resultQueue <- &result:
		w.WriteHeader(http.StatusAccepted)
	default:
		http.Error(w, "Result queue full", http.StatusServiceUnavailable)
	}
}

func (ds *DistributedScheduler) handleHealth(w http.ResponseWriter, r *http.Request) {
	stats := ds.BaseScheduler.Stats()
	health := map[string]interface{}{
		"node_id":         ds.nodeID,
		"is_leader":       atomic.LoadInt32(&ds.isLeader) == 1,
		"leader_id":       ds.leaderID,
		"tasks_scheduled": stats.TasksScheduled,
		"tasks_completed": stats.TasksCompleted,
		"load":            ds.calculateLoad(),
		"peers":           len(ds.peers),
		"status":          NodeStatusActive,
		"uptime":          time.Since(ds.BaseScheduler.startTime),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(health)
}

func (ds *DistributedScheduler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	ds.metrics.mutex.RLock()
	defer ds.metrics.mutex.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(ds.metrics)
}

func (ds *DistributedScheduler) handlePeers(w http.ResponseWriter, r *http.Request) {
	ds.peersMutex.RLock()
	defer ds.peersMutex.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(ds.peers)
}

func (ds *DistributedScheduler) handleLeaderInfo(w http.ResponseWriter, r *http.Request) {
	info := map[string]interface{}{
		"leader_id":      ds.leaderID,
		"is_leader":      atomic.LoadInt32(&ds.isLeader) == 1,
		"election_count": ds.metrics.LeaderElections,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(info)
}

func (ds *DistributedScheduler) handleNodeDiscovery(w http.ResponseWriter, r *http.Request) {
	nodeInfo := ds.getNodeInfo()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(nodeInfo)
}

func (ds *DistributedScheduler) processDistributedTasks() {
	for {
		select {
		case <-ds.ctx.Done():
			return
		case task := <-ds.taskQueue:
			ds.executeDistributedTask(task)
		}
	}
}

func (ds *DistributedScheduler) executeDistributedTask(serTask *SerializableTask) {
	start := time.Now()

	taskFunc, err := serTask.Deserialize()
	if err != nil {
		log.Printf("Failed to deserialize task %d: %v", serTask.ID, err)
		ds.sendTaskResult(&TaskResult{
			TaskID:      serTask.ID,
			Success:     false,
			Error:       err.Error(),
			Duration:    time.Since(start),
			NodeID:      ds.nodeID,
			CompletedAt: time.Now(),
		}, serTask.OriginNode)
		return
	}

	taskFunc()

	duration := time.Since(start)
	atomic.AddInt64(&ds.metrics.TasksCompleted, 1)

	ds.sendTaskResult(&TaskResult{
		TaskID:      serTask.ID,
		Success:     true,
		Error:       "",
		Duration:    duration,
		NodeID:      ds.nodeID,
		CompletedAt: time.Now(),
	}, serTask.OriginNode)
}

func (ds *DistributedScheduler) processTaskResults() {
	for {
		select {
		case <-ds.ctx.Done():
			return
		case result := <-ds.resultQueue:
			log.Printf("Task %d completed on node %s in %v", result.TaskID, result.NodeID, result.Duration)
		}
	}
}

func (ds *DistributedScheduler) sendTaskResult(result *TaskResult, originNode string) {
	if originNode == ds.nodeID {
		return
	}

	ds.peersMutex.RLock()
	peer, exists := ds.peers[originNode]
	ds.peersMutex.RUnlock()

	if !exists {
		return
	}

	client := &http.Client{Timeout: 5 * time.Second}
	data, _ := json.Marshal(result)

	resp, err := client.Post(fmt.Sprintf("http://%s/result", peer.Address),
		"application/json", bytes.NewBuffer(data))
	if err != nil {
		return
	}
	defer resp.Body.Close()
}

func (ds *DistributedScheduler) ScheduleSerializableTask(taskType string, params map[string]interface{}, id int, priority int) error {
	serTask, err := SerializeTask(nil, taskType, params, id, priority, ds.nodeID)
	if err != nil {
		return err
	}

	if atomic.LoadInt32(&ds.isLeader) == 1 {
		bestNode := ds.loadBalancer.SelectNode(ds.peers, ds.nodeID)

		if bestNode == ds.nodeID {
			select {
			case ds.taskQueue <- serTask:
				atomic.AddInt64(&ds.metrics.TasksDistributed, 1)
				return nil
			default:
				return fmt.Errorf("local queue full")
			}
		}

		return ds.sendTaskToNode(bestNode, serTask)
	} else {
		select {
		case ds.taskQueue <- serTask:
			atomic.AddInt64(&ds.metrics.TasksReceived, 1)
			return nil
		default:
			return fmt.Errorf("local queue full")
		}
	}
}

func (ds *DistributedScheduler) sendTaskToNode(nodeID string, task *SerializableTask) error {
	ds.peersMutex.RLock()
	peer, exists := ds.peers[nodeID]
	ds.peersMutex.RUnlock()

	if !exists {
		return fmt.Errorf("node %s not found", nodeID)
	}

	client := &http.Client{Timeout: 10 * time.Second}
	data, err := json.Marshal(task)
	if err != nil {
		return err
	}

	resp, err := client.Post(fmt.Sprintf("http://%s/task", peer.Address),
		"application/json", bytes.NewBuffer(data))
	if err != nil {
		peer.Status = NodeStatusSuspected
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("task rejected by node %s", nodeID)
	}

	atomic.AddInt64(&ds.metrics.TasksDistributed, 1)
	return nil
}

func (lb *LoadBalancer) SelectNode(peers map[string]*NodeInfo, currentNode string) string {
	allNodes := []string{currentNode}
	for nodeID, peer := range peers {
		if peer.Status == NodeStatusActive {
			allNodes = append(allNodes, nodeID)
		}
	}

	if len(allNodes) == 1 {
		return currentNode
	}

	switch lb.strategy {
	case StrategyLeastLoaded:
		return lb.selectLeastLoaded(peers, currentNode)
	case StrategyLatencyBased:
		return lb.selectByLatency(peers, currentNode)
	default:
		return lb.selectRoundRobin(allNodes)
	}
}

func (lb *LoadBalancer) selectLeastLoaded(peers map[string]*NodeInfo, currentNode string) string {
	bestNode := currentNode
	minLoad := 1.0

	for nodeID, peer := range peers {
		if peer.Status == NodeStatusActive && peer.Load < minLoad {
			minLoad = peer.Load
			bestNode = nodeID
		}
	}

	return bestNode
}

func (lb *LoadBalancer) selectByLatency(peers map[string]*NodeInfo, currentNode string) string {
	bestNode := currentNode
	minLatency := time.Hour

	for nodeID, peer := range peers {
		if peer.Status == NodeStatusActive && peer.AverageLatency < minLatency {
			minLatency = peer.AverageLatency
			bestNode = nodeID
		}
	}

	return bestNode
}

func (lb *LoadBalancer) selectRoundRobin(allNodes []string) string {
	if len(allNodes) == 0 {
		return ""
	}

	lb.roundRobinIndex = (lb.roundRobinIndex + 1) % len(allNodes)
	return allNodes[lb.roundRobinIndex]
}

func (ds *DistributedScheduler) startLeaderElection() {
	ds.electLeader()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ds.ctx.Done():
			return
		case <-ticker.C:
			ds.electLeader()
		}
	}
}

func (ds *DistributedScheduler) electLeader() {
	ds.peersMutex.RLock()
	activeNodes := []string{ds.nodeID}
	for nodeID, peer := range ds.peers {
		if peer.Status == NodeStatusActive {
			activeNodes = append(activeNodes, nodeID)
		}
	}
	ds.peersMutex.RUnlock()

	if len(activeNodes) == 1 {
		if atomic.LoadInt32(&ds.isLeader) == 0 {
			atomic.StoreInt32(&ds.isLeader, 1)
			ds.metrics.LeaderElections++
			log.Printf("I am now the leader (single node)!")
		}
		return
	}

	leader := activeNodes[0]
	for _, node := range activeNodes {
		if node < leader {
			leader = node
		}
	}

	oldLeader := ds.leaderID
	ds.leaderID = leader

	if leader == ds.nodeID {
		if atomic.CompareAndSwapInt32(&ds.isLeader, 0, 1) {
			log.Printf("I am now the leader!")
			ds.metrics.LeaderElections++
		}
	} else {
		atomic.StoreInt32(&ds.isLeader, 0)
	}

	if oldLeader != leader {
		log.Printf("Leader changed from %s to %s", oldLeader, leader)
	}
}

func (ds *DistributedScheduler) triggerLeaderElection() {
	ds.metrics.LeaderElections++
	go ds.electLeader()
}

func (ds *DistributedScheduler) handleHeartbeat(msg GossipMessage) {
	nodeInfo, ok := msg.Payload.(*NodeInfo)
	if !ok {
		return
	}

	ds.peersMutex.Lock()
	defer ds.peersMutex.Unlock()

	if existing, exists := ds.peers[msg.From]; exists {
		existing.Load = nodeInfo.Load
		existing.LastSeen = time.Now()
		existing.Status = NodeStatusActive
		existing.TasksProcessed = nodeInfo.TasksProcessed
		existing.TasksCompleted = nodeInfo.TasksCompleted
		existing.AverageLatency = nodeInfo.AverageLatency
	} else {
		nodeInfo.LastSeen = time.Now()
		ds.peers[msg.From] = nodeInfo
		log.Printf("New node discovered: %s at %s", msg.From, nodeInfo.Address)
	}
}

func (ds *DistributedScheduler) handleDiscovery(msg GossipMessage) {
	payload, ok := msg.Payload.(map[string]interface{})
	if !ok {
		return
	}

	nodeID, _ := payload["node_id"].(string)
	address, _ := payload["address"].(string)

	if nodeID != ds.nodeID {
		ds.addPeer(nodeID, address)
	}
}

func (ds *DistributedScheduler) handleLeaderElection(_ GossipMessage) {
	ds.electLeader()
}

func (ds *DistributedScheduler) handleLoadUpdate(msg GossipMessage) {
	payload, ok := msg.Payload.(map[string]interface{})
	if !ok {
		return
	}

	load, _ := payload["load"].(float64)

	ds.peersMutex.Lock()
	if peer, exists := ds.peers[msg.From]; exists {
		peer.Load = load
		peer.LastSeen = time.Now()
	}
	ds.peersMutex.Unlock()
}

func (ds *DistributedScheduler) addPeer(nodeID, address string) {
	ds.peersMutex.Lock()
	defer ds.peersMutex.Unlock()

	if _, exists := ds.peers[nodeID]; !exists {
		ds.peers[nodeID] = &NodeInfo{
			ID:       nodeID,
			Address:  address,
			LastSeen: time.Now(),
			Status:   NodeStatusActive,
		}
		log.Printf("Added peer: %s at %s", nodeID, address)
	}
}

func (ds *DistributedScheduler) sendGossipMessage(address string, msg GossipMessage) {
	client := &http.Client{Timeout: 3 * time.Second}

	msg.Timestamp = time.Now()
	msg.MessageID = fmt.Sprintf("%s-%d", ds.nodeID, time.Now().UnixNano())

	data, err := json.Marshal(msg)
	if err != nil {
		return
	}

	resp, err := client.Post(fmt.Sprintf("http://%s/gossip", address),
		"application/json", bytes.NewBuffer(data))
	if err != nil {
		return
	}
	defer resp.Body.Close()
}

func (ds *DistributedScheduler) JoinCluster(seedNodes []string) error {
	for _, seed := range seedNodes {
		msg := GossipMessage{
			Type: "discovery",
			Payload: map[string]interface{}{
				"node_id": ds.nodeID,
				"address": ds.address,
			},
			From: ds.nodeID,
		}

		ds.sendGossipMessage(seed, msg)

		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get(fmt.Sprintf("http://%s/discover", seed))
		if err != nil {
			continue
		}

		var nodeInfo NodeInfo
		if err := json.NewDecoder(resp.Body).Decode(&nodeInfo); err == nil {
			ds.addPeer(nodeInfo.ID, nodeInfo.Address)
		}
		resp.Body.Close()
	}

	return nil
}

func (ds *DistributedScheduler) Stop() {
	ds.cancel()
	ds.BaseScheduler.Stop()

	if ds.heartbeatTicker != nil {
		ds.heartbeatTicker.Stop()
	}
	if ds.discoveryTicker != nil {
		ds.discoveryTicker.Stop()
	}

	if ds.gossipServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ds.gossipServer.Shutdown(ctx)
	}
}

func (ds *DistributedScheduler) GetMetrics() *DistributedMetrics {
	ds.metrics.mutex.RLock()
	defer ds.metrics.mutex.RUnlock()

	return &DistributedMetrics{
		TasksDistributed:  ds.metrics.TasksDistributed,
		TasksReceived:     ds.metrics.TasksReceived,
		TasksCompleted:    ds.metrics.TasksCompleted,
		TasksFailed:       ds.metrics.TasksFailed,
		NetworkLatency:    ds.metrics.NetworkLatency,
		ClusterSize:       len(ds.peers) + 1,
		LeaderElections:   ds.metrics.LeaderElections,
		NodeFailures:      ds.metrics.NodeFailures,
		LoadBalanceEvents: ds.metrics.LoadBalanceEvents,
	}
}
