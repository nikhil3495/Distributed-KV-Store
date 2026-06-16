package raft

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "github.com/google-campus/distributed-kv/internal/grpc"
	"github.com/google-campus/distributed-kv/internal/storage"
)

type testCluster struct {
	t       *testing.T
	nodes   map[string]*RaftNode
	servers map[string]*grpc.Server
	tempDir string
	mu      sync.Mutex
}

func newTestCluster(t *testing.T, size int) *testCluster {
	tempDir, err := os.MkdirTemp("", "raft-cluster-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	cluster := &testCluster{
		t:       t,
		nodes:   make(map[string]*RaftNode),
		servers: make(map[string]*grpc.Server),
		tempDir: tempDir,
	}

	// 1. Allocate listeners and addresses
	addresses := make(map[string]string)
	listeners := make(map[string]net.Listener)
	for i := 1; i <= size; i++ {
		nodeID := fmt.Sprintf("node-%d", i)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to listen on port: %v", err)
		}
		listeners[nodeID] = lis
		addresses[nodeID] = lis.Addr().String()
	}

	// 2. Create nodes and start gRPC servers
	for i := 1; i <= size; i++ {
		nodeID := fmt.Sprintf("node-%d", i)
		kv := storage.NewMemEngine()
		walPath := filepath.Join(tempDir, fmt.Sprintf("%s.wal", nodeID))

		node, err := NewRaftNode(nodeID, addresses, kv, walPath)
		if err != nil {
			t.Fatalf("failed to create raft node: %v", err)
		}

		grpcServer := grpc.NewServer()
		pb.RegisterRaftConsensusServer(grpcServer, node)
		pb.RegisterKVServiceServer(grpcServer, node)

		cluster.nodes[nodeID] = node
		cluster.servers[nodeID] = grpcServer

		// Start gRPC server
		go func(lis net.Listener, srv *grpc.Server) {
			_ = srv.Serve(lis)
		}(listeners[nodeID], grpcServer)
	}

	// 3. Start Raft logic on each node
	for _, node := range cluster.nodes {
		node.Start()
	}

	return cluster
}

func (c *testCluster) shutdown() {
	for _, srv := range c.servers {
		srv.GracefulStop()
	}
	for _, node := range c.nodes {
		node.Stop()
	}
	_ = os.RemoveAll(c.tempDir)
}

func (c *testCluster) getLeader() *RaftNode {
	for _, node := range c.nodes {
		_, _, state := node.GetNodeState()
		if state == StateLeader {
			return node
		}
	}
	return nil
}

func (c *testCluster) waitElection(timeout time.Duration) *RaftNode {
	start := time.Now()
	for time.Since(start) < timeout {
		if leader := c.getLeader(); leader != nil {
			return leader
		}
		time.Sleep(50 * time.Millisecond)
	}
	return nil
}

func TestRaftElection(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitElection(2 * time.Second)
	if leader == nil {
		t.Fatalf("expected leader to be elected within timeout")
	}

	term, _, state := leader.GetNodeState()
	if state != StateLeader {
		t.Fatalf("expected leader state, got %v", state)
	}
	if term == 0 {
		t.Fatalf("expected positive election term, got %d", term)
	}
}

func TestRaftReplication(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitElection(2 * time.Second)
	if leader == nil {
		t.Fatalf("failed to elect leader")
	}

	// Client writes via Put
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	res, err := leader.Put(ctx, &pb.PutRequest{Key: "hello", Value: "world"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Success {
		t.Fatalf("Put failed: %s", res.Error)
	}

	// Verify replication on all nodes (wait a moment for commit sync)
	time.Sleep(200 * time.Millisecond)

	for id, node := range cluster.nodes {
		val, err := node.kvEngine.Get("hello")
		if err != nil {
			t.Fatalf("node %s failed to get: %v", id, err)
		}
		if val != "world" {
			t.Fatalf("node %s: expected world, got %s", id, val)
		}
	}
}

func TestRaftLeaderReelection(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitElection(2 * time.Second)
	if leader == nil {
		t.Fatalf("failed to elect leader")
	}

	leaderID := leader.id
	term1, _, _ := leader.GetNodeState()

	// Stop/Kill leader gRPC server and node
	cluster.servers[leaderID].Stop()
	cluster.nodes[leaderID].Stop()

	// Wait for a new leader to be elected
	newLeader := cluster.waitElection(3 * time.Second)
	if newLeader == nil {
		t.Fatalf("expected new leader to be elected after crash")
	}

	if newLeader.id == leaderID {
		t.Fatalf("expected different leader ID, got crashed leader %s", newLeader.id)
	}

	term2, _, _ := newLeader.GetNodeState()
	if term2 <= term1 {
		t.Fatalf("expected term to increment after reelection, term1=%d, term2=%d", term1, term2)
	}
}

func TestRaftPartitionChaos(t *testing.T) {
	cluster := newTestCluster(t, 5)
	defer cluster.shutdown()

	leader := cluster.waitElection(2 * time.Second)
	if leader == nil {
		t.Fatalf("failed to elect initial leader")
	}

	// Partition the cluster: {leader, peer1} vs {peer2, peer3, peer4}
	// Let's identify the peers
	leaderID := leader.id
	var peersInLeaderPartition []string
	var peersInMajorityPartition []string

	count := 0
	for id := range cluster.nodes {
		if id == leaderID {
			continue
		}
		if count == 0 {
			peersInLeaderPartition = append(peersInLeaderPartition, id)
		} else {
			peersInMajorityPartition = append(peersInMajorityPartition, id)
		}
		count++
	}

	// Simulate partition by dropping messages between partitions
	// For all nodes in leader partition, disable connectivity to majority partition
	allLeaderSide := append([]string{leaderID}, peersInLeaderPartition...)

	for _, lSide := range allLeaderSide {
		for _, mSide := range peersInMajorityPartition {
			cluster.nodes[lSide].MockPartition(mSide, false)
			cluster.nodes[mSide].MockPartition(lSide, false)
		}
	}

	// Wait for election on majority partition
	time.Sleep(1 * time.Second)

	// Write to partitioned leader (minority: 2 nodes out of 5)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	res, err := leader.Put(ctx, &pb.PutRequest{Key: "minority_key", Value: "fail"})
	if err == nil && res.Success {
		t.Fatalf("expected Put to fail in partitioned minority partition")
	}

	// Find the new leader in majority partition
	var majorityLeader *RaftNode
	for _, mSide := range peersInMajorityPartition {
		_, _, state := cluster.nodes[mSide].GetNodeState()
		if state == StateLeader {
			majorityLeader = cluster.nodes[mSide]
			break
		}
	}

	if majorityLeader == nil {
		t.Fatalf("expected a new leader to be elected in majority partition")
	}

	// Write to majority leader (succeeds because 3 nodes is a quorum)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel2()
	res2, err := majorityLeader.Put(ctx2, &pb.PutRequest{Key: "majority_key", Value: "success"})
	if err != nil || !res2.Success {
		t.Fatalf("expected Put to succeed in majority partition, err=%v, res=%+v", err, res2)
	}

	// Heal the partition!
	for _, lSide := range allLeaderSide {
		for _, mSide := range peersInMajorityPartition {
			cluster.nodes[lSide].MockPartition(mSide, true)
			cluster.nodes[mSide].MockPartition(lSide, true)
		}
	}

	// Wait for log synchronization
	time.Sleep(1 * time.Second)

	// Verify healed leader (majority leader should still be leader or new election converged)
	healedLeader := cluster.waitElection(2 * time.Second)
	if healedLeader == nil {
		t.Fatalf("failed to stabilize after partition heal")
	}

	// Check if all nodes synchronized the majority key-value write
	for id, node := range cluster.nodes {
		val, err := node.kvEngine.Get("majority_key")
		if err != nil {
			t.Fatalf("node %s did not replicate majority key: %v", id, err)
		}
		if val != "success" {
			t.Fatalf("node %s: expected success, got %s", id, val)
		}
	}
}

func TestRaftSnapshotBasic(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitElection(2 * time.Second)
	if leader == nil {
		t.Fatalf("failed to elect leader")
	}

	// 1. Put some keys
	ctx := context.Background()
	_, _ = leader.Put(ctx, &pb.PutRequest{Key: "snap_key_1", Value: "val-1"})
	_, _ = leader.Put(ctx, &pb.PutRequest{Key: "snap_key_2", Value: "val-2"})

	time.Sleep(200 * time.Millisecond)

	// 2. Take snapshot on leader
	err := leader.TakeSnapshot()
	if err != nil {
		t.Fatalf("failed to take snapshot: %v", err)
	}

	// Verify log is truncated
	leader.mu.Lock()
	if leader.snapshotIndex == 0 {
		leader.mu.Unlock()
		t.Fatalf("expected positive snapshot index")
	}
	leader.mu.Unlock()

	// 3. Crash and restart the leader node
	leaderID := leader.id
	cluster.servers[leaderID].Stop()
	cluster.nodes[leaderID].Stop()

	// Re-create node using same storage engine instance and WAL
	kv := storage.NewMemEngine() // new instance, will load snapshot
	walPath := filepath.Join(cluster.tempDir, fmt.Sprintf("%s.wal", leaderID))
	node, err := NewRaftNode(leaderID, cluster.nodes[leaderID].peers, kv, walPath)
	if err != nil {
		t.Fatalf("failed to recreate raft node: %v", err)
	}

	// Verify node loaded state from snapshot
	val, err := node.kvEngine.Get("snap_key_1")
	if err != nil || val != "val-1" {
		t.Fatalf("failed to recover snap_key_1: %v, val=%s", err, val)
	}
}

func TestRaftInstallSnapshot(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.shutdown()

	leader := cluster.waitElection(2 * time.Second)
	if leader == nil {
		t.Fatalf("failed to elect leader")
	}

	// Identify peer to partition
	var peerID string
	for id := range cluster.nodes {
		if id != leader.id {
			peerID = id
			break
		}
	}

	// 1. Partition peer
	leader.MockPartition(peerID, false)
	cluster.nodes[peerID].MockPartition(leader.id, false)

	// 2. Write keys to leader (replicated to only other active peer, commits succeed because quorum is 2/3)
	ctx := context.Background()
	_, _ = leader.Put(ctx, &pb.PutRequest{Key: "k1", Value: "v1"})
	_, _ = leader.Put(ctx, &pb.PutRequest{Key: "k2", Value: "v2"})
	time.Sleep(200 * time.Millisecond)

	// 3. Take snapshot on leader, compacting logs
	err := leader.TakeSnapshot()
	if err != nil {
		t.Fatalf("failed to take snapshot: %v", err)
	}

	// 4. Heal partition
	leader.MockPartition(peerID, true)
	cluster.nodes[peerID].MockPartition(leader.id, true)

	// Wait for InstallSnapshot RPC and state synchronization
	time.Sleep(1 * time.Second)

	// Verify lagging peer received snapshot and restored state
	val, err := cluster.nodes[peerID].kvEngine.Get("k1")
	if err != nil {
		t.Fatalf("partitioned peer failed to get key after snapshot install: %v", err)
	}
	if val != "v1" {
		t.Fatalf("expected v1, got %s", val)
	}
}

