package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/google-campus/distributed-kv/internal/grpc"
	"github.com/google-campus/distributed-kv/internal/metrics"
	"github.com/google-campus/distributed-kv/internal/snapshot"
	"github.com/google-campus/distributed-kv/internal/storage"
)

type NodeState int

const (
	StateFollower NodeState = iota
	StateCandidate
	StateLeader
)

func (s NodeState) String() string {
	switch s {
	case StateFollower:
		return "Follower"
	case StateCandidate:
		return "Candidate"
	case StateLeader:
		return "Leader"
	}
	return "Unknown"
}

type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

// RaftNode implements the Raft consensus and KV services.
type RaftNode struct {
	pb.UnimplementedRaftConsensusServer
	pb.UnimplementedKVServiceServer

	mu          sync.Mutex
	id          string
	peers       map[string]string // peerID -> address
	state       NodeState
	leaderID    string
	activeNodes map[string]bool // Used to mock network partition (chaos)

	// Persistent state
	currentTerm uint64
	votedFor    string
	log         []*pb.LogEntry

	// Volatile state (all nodes)
	commitIndex uint64
	lastApplied uint64

	// Volatile state (leaders)
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	// Storage, WAL and Snapshots
	kvEngine      storage.Engine
	wal           *storage.WAL
	snapshotIndex uint64
	snapshotTerm  uint64
	walPath       string

	// Timers & Coordination
	electionTimeout time.Duration
	lastHeartbeat   time.Time
	stopCh          chan struct{}
	applyCh         chan *pb.LogEntry

	// gRPC connections
	clients map[string]pb.RaftConsensusClient
	conns   map[string]*grpc.ClientConn

	// Client waiters
	commitWaiters map[uint64]chan struct{}

	stopOnce sync.Once
}

// NewRaftNode creates and initializes a RaftNode.
func NewRaftNode(id string, peers map[string]string, kv storage.Engine, walPath string) (*RaftNode, error) {
	wal, err := storage.OpenWAL(walPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL: %v", err)
	}

	rn := &RaftNode{
		id:            id,
		peers:         peers,
		state:         StateFollower,
		activeNodes:   make(map[string]bool),
		log:           make([]*pb.LogEntry, 0),
		kvEngine:      kv,
		wal:           wal,
		walPath:       walPath,
		stopCh:        make(chan struct{}),
		applyCh:       make(chan *pb.LogEntry, 100),
		clients:       make(map[string]pb.RaftConsensusClient),
		conns:         make(map[string]*grpc.ClientConn),
		nextIndex:     make(map[string]uint64),
		matchIndex:    make(map[string]uint64),
		lastHeartbeat: time.Now(),
		commitWaiters: make(map[uint64]chan struct{}),
	}

	// Active nodes default to true (no partition)
	for peerID := range peers {
		rn.activeNodes[peerID] = true
	}
	rn.activeNodes[id] = true

	// Add dummy entry at index 0 so log is 1-indexed
	rn.log = append(rn.log, &pb.LogEntry{Index: 0, Term: 0})

	// Replay WAL
	if err := rn.replayWAL(); err != nil {
		return nil, fmt.Errorf("failed to replay WAL: %v", err)
	}

	rn.resetElectionTimeout()
	rn.updateMetrics()
	return rn, nil
}

// Start launches background goroutines for election and application of committed entries.
func (rn *RaftNode) Start() {
	// Initialize gRPC clients
	rn.mu.Lock()
	for peerID, addr := range rn.peers {
		if peerID == rn.id {
			continue
		}
		// Connect to peer (non-blocking)
		conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			rn.conns[peerID] = conn
			rn.clients[peerID] = pb.NewRaftConsensusClient(conn)
		}
	}
	rn.mu.Unlock()

	go rn.electionLoop()
	go rn.applyLoop()
}

// Stop shuts down the node.
func (rn *RaftNode) Stop() {
	rn.stopOnce.Do(func() {
		close(rn.stopCh)
		rn.mu.Lock()
		defer rn.mu.Unlock()
		rn.state = StateFollower
		rn.leaderID = ""
		for _, conn := range rn.conns {
			_ = conn.Close()
		}
		_ = rn.wal.Close()
	})
}

// replayWAL reads the WAL file to restore term, votes, and uncommitted log entries.
func (rn *RaftNode) replayWAL() error {
	snapDir := filepath.Dir(rn.walPath)
	snapPath, _, _, err := snapshot.FindLatestSnapshot(snapDir)
	if err == nil && snapPath != "" {
		state, lastIdx, lastTerm, err := snapshot.LoadSnapshot(snapPath)
		if err == nil {
			_ = rn.kvEngine.SetState(state)
			rn.snapshotIndex = lastIdx
			rn.snapshotTerm = lastTerm
			rn.commitIndex = lastIdx
			rn.lastApplied = lastIdx

			// Reset the log to start from snapshot
			rn.log = make([]*pb.LogEntry, 0)
			for uint64(len(rn.log)) <= lastIdx {
				rn.log = append(rn.log, nil)
			}
			rn.log[lastIdx] = &pb.LogEntry{Index: lastIdx, Term: lastTerm}
		}
	}

	entries, term, vote, lastSnapIndex, lastSnapTerm, err := rn.wal.ReadAll()
	if err != nil && err != storage.ErrShortRead {
		return err
	}

	if term > 0 {
		rn.currentTerm = term
		rn.votedFor = vote
	}

	// Use WAL snapshot markers if they are more recent
	if lastSnapIndex > rn.snapshotIndex {
		rn.snapshotIndex = lastSnapIndex
		rn.snapshotTerm = lastSnapTerm
		if rn.commitIndex < lastSnapIndex {
			rn.commitIndex = lastSnapIndex
			rn.lastApplied = lastSnapIndex
		}
		// Reset log to match this snapshot
		if uint64(len(rn.log)) <= lastSnapIndex {
			rn.log = make([]*pb.LogEntry, 0)
			for uint64(len(rn.log)) <= lastSnapIndex {
				rn.log = append(rn.log, nil)
			}
			rn.log[lastSnapIndex] = &pb.LogEntry{Index: lastSnapIndex, Term: lastSnapTerm}
		}
	}

	// Rebuild the in-memory log from the recovered entries
	for _, entry := range entries {
		if entry.Index < rn.snapshotIndex {
			continue // Skip entries prior to snapshot index
		}
		// Truncate/extend to fit this entry index
		for uint64(len(rn.log)) <= entry.Index {
			rn.log = append(rn.log, nil)
		}
		rn.log[entry.Index] = &pb.LogEntry{
			Index: entry.Index,
			Term:  entry.Term,
			Data:  entry.Data,
		}
	}

	// Replay committed logs to state machine
	for i := int(rn.snapshotIndex) + 1; i < len(rn.log); i++ {
		if i > 0 && rn.log[i] != nil {
			_ = rn.applyToStateMachine(rn.log[i])
			rn.lastApplied = uint64(i)
		}
	}

	return nil
}

// resetElectionTimeout generates a randomized duration between 150ms-300ms.
func (rn *RaftNode) resetElectionTimeout() {
	rn.electionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond
	rn.lastHeartbeat = time.Now()
}

// electionLoop monitors the election timeout.
func (rn *RaftNode) electionLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-rn.stopCh:
			return
		case <-ticker.C:
			rn.checkElectionTimeout()
		}
	}
}

func (rn *RaftNode) checkElectionTimeout() {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.state == StateLeader {
		// If leader, send heartbeat every 50ms
		if time.Since(rn.lastHeartbeat) >= 50*time.Millisecond {
			rn.sendHeartbeats()
		}
		return
	}

	// Follower/Candidate: check if election timeout elapsed
	if time.Since(rn.lastHeartbeat) >= rn.electionTimeout {
		rn.startElection()
	}
}

// startElection transitions to Candidate and broadcasts RequestVote requests.
func (rn *RaftNode) startElection() {
	rn.state = StateCandidate
	rn.currentTerm++
	rn.votedFor = rn.id
	_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
	rn.resetElectionTimeout()

	lastLogIndex := uint64(len(rn.log) - 1)
	lastLogTerm := rn.log[lastLogIndex].Term

	term := rn.currentTerm
	id := rn.id

	votesGranted := 1 // Vote for self
	var voteMu sync.Mutex

	for peerID, client := range rn.clients {
		if !rn.activeNodes[peerID] {
			continue // Skip partitioned peers
		}
		go func(pID string, cl pb.RaftConsensusClient) {
			req := &pb.RequestVoteRequest{
				Term:         term,
				CandidateId:  id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			res, err := cl.RequestVote(ctx, req)
			if err != nil {
				return
			}

			rn.mu.Lock()
			defer rn.mu.Unlock()

			if res.Term > rn.currentTerm {
				rn.currentTerm = res.Term
				rn.state = StateFollower
				rn.votedFor = ""
				_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
				rn.resetElectionTimeout()
				return
			}

			if rn.state == StateCandidate && res.VoteGranted && res.Term == rn.currentTerm {
				voteMu.Lock()
				votesGranted++
				// Check majority
				if votesGranted > (len(rn.peers))/2 {
					rn.state = StateLeader
					rn.leaderID = rn.id
					// Initialize volatile leader state
					for pid := range rn.peers {
						rn.nextIndex[pid] = uint64(len(rn.log))
						rn.matchIndex[pid] = 0
					}
					rn.sendHeartbeats()
				}
				voteMu.Unlock()
			}
		}(peerID, client)
	}
}

// sendHeartbeats broadcasts heartbeat AppendEntries RPCs.
func (rn *RaftNode) sendHeartbeats() {
	rn.lastHeartbeat = time.Now()
	term := rn.currentTerm
	id := rn.id
	commitIdx := rn.commitIndex

	for peerID, client := range rn.clients {
		if !rn.activeNodes[peerID] {
			continue // Skip partitioned peers
		}

		nextIdx := rn.nextIndex[peerID]

		// Check if we need to send a snapshot instead of AppendEntries
		if nextIdx <= rn.snapshotIndex {
			state := rn.kvEngine.GetState()
			stateBytes, _ := json.Marshal(state)
			snapIdx := rn.snapshotIndex
			snapTerm := rn.snapshotTerm

			go func(pID string, cl pb.RaftConsensusClient, sIdx, sTerm uint64, sData []byte) {
				req := &pb.InstallSnapshotRequest{
					Term:              term,
					LeaderId:          id,
					LastIncludedIndex: sIdx,
					LastIncludedTerm:  sTerm,
					Data:              sData,
				}

				ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
				defer cancel()

				res, err := cl.InstallSnapshot(ctx, req)
				if err != nil {
					return
				}

				rn.mu.Lock()
				defer rn.mu.Unlock()

				if res.Term > rn.currentTerm {
					rn.currentTerm = res.Term
					rn.state = StateFollower
					rn.votedFor = ""
					_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
					rn.resetElectionTimeout()
					return
				}

				if rn.state == StateLeader && term == rn.currentTerm {
					rn.matchIndex[pID] = sIdx
					rn.nextIndex[pID] = sIdx + 1
				}
			}(peerID, client, snapIdx, snapTerm, stateBytes)
			continue
		}

		prevLogIndex := nextIdx - 1
		prevLogTerm := rn.log[prevLogIndex].Term

		// Log entries to replicate (if any)
		var entries []*pb.LogEntry
		if uint64(len(rn.log)) > nextIdx {
			entries = rn.log[nextIdx:]
		}

		go func(pID string, cl pb.RaftConsensusClient, prevIndex, prevTerm uint64, ents []*pb.LogEntry) {
			req := &pb.AppendEntriesRequest{
				Term:         term,
				LeaderId:     id,
				PrevLogIndex: prevIndex,
				PrevLogTerm:  prevTerm,
				Entries:      ents,
				LeaderCommit: commitIdx,
			}

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			res, err := cl.AppendEntries(ctx, req)
			if err != nil {
				return
			}

			rn.mu.Lock()
			defer rn.mu.Unlock()

			if res.Term > rn.currentTerm {
				rn.currentTerm = res.Term
				rn.state = StateFollower
				rn.votedFor = ""
				_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
				rn.resetElectionTimeout()
				return
			}

			if rn.state == StateLeader && term == rn.currentTerm {
				if res.Success {
					// Update nextIndex and matchIndex
					if len(ents) > 0 {
						rn.matchIndex[pID] = prevIndex + uint64(len(ents))
						rn.nextIndex[pID] = rn.matchIndex[pID] + 1
						rn.updateCommitIndex()
					}
				} else {
					// Step back nextIndex on failure
					if rn.nextIndex[pID] > 1 {
						rn.nextIndex[pID]--
					}
				}
			}
		}(peerID, client, prevLogIndex, prevLogTerm, entries)
	}
}

// updateCommitIndex checks if there is an N > commitIndex such that a majority
// of matchIndex[i] >= N, and log[N].term == currentTerm.
func (rn *RaftNode) updateCommitIndex() {
	for n := uint64(len(rn.log) - 1); n > rn.commitIndex; n-- {
		if rn.log[n].Term != rn.currentTerm {
			continue // Only commit entries from current term directly
		}

		count := 1 // Count self
		for pid, mIdx := range rn.matchIndex {
			if pid == rn.id {
				continue
			}
			if mIdx >= n {
				count++
			}
		}

		if count > (len(rn.peers))/2 {
			rn.commitIndex = n
			rn.triggerApply()
			break
		}
	}
}

// triggerApply sends new committed entries to applyCh.
func (rn *RaftNode) triggerApply() {
	for rn.lastApplied < rn.commitIndex {
		rn.lastApplied++
		rn.applyCh <- rn.log[rn.lastApplied]
		if ch, ok := rn.commitWaiters[rn.lastApplied]; ok {
			close(ch)
			delete(rn.commitWaiters, rn.lastApplied)
		}
	}
	rn.updateMetrics()
}

// applyLoop listens for committed entries and applies them to state machine.
func (rn *RaftNode) applyLoop() {
	for {
		select {
		case <-rn.stopCh:
			return
		case entry := <-rn.applyCh:
			_ = rn.applyToStateMachine(entry)
		}
	}
}

func (rn *RaftNode) applyToStateMachine(entry *pb.LogEntry) error {
	if entry.Data == nil || len(entry.Data) == 0 {
		return nil // Nop command (heartbeat)
	}

	var cmd Command
	if err := json.Unmarshal(entry.Data, &cmd); err != nil {
		return err
	}

	switch cmd.Op {
	case "PUT":
		return rn.kvEngine.Put(cmd.Key, cmd.Value)
	case "DELETE":
		return rn.kvEngine.Delete(cmd.Key)
	}
	return nil
}

// RequestVote implementation.
func (rn *RaftNode) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	res := &pb.RequestVoteResponse{Term: rn.currentTerm, VoteGranted: false}

	// 1. Term check
	if req.Term < rn.currentTerm {
		return res, nil
	}

	if req.Term > rn.currentTerm {
		rn.currentTerm = req.Term
		rn.state = StateFollower
		rn.votedFor = ""
		_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
		rn.resetElectionTimeout()
	}

	// 2. Voted check & Log completeness check
	lastLogIndex := uint64(len(rn.log) - 1)
	lastLogTerm := rn.log[lastLogIndex].Term

	logUpToDate := false
	if req.LastLogTerm > lastLogTerm {
		logUpToDate = true
	} else if req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex {
		logUpToDate = true
	}

	if (rn.votedFor == "" || rn.votedFor == req.CandidateId) && logUpToDate {
		rn.votedFor = req.CandidateId
		_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
		res.VoteGranted = true
		rn.resetElectionTimeout()
	}

	res.Term = rn.currentTerm
	return res, nil
}

// AppendEntries implementation.
func (rn *RaftNode) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	res := &pb.AppendEntriesResponse{Term: rn.currentTerm, Success: false}

	// 1. Term check
	if req.Term < rn.currentTerm {
		return res, nil
	}

	if req.Term > rn.currentTerm || rn.state == StateCandidate {
		rn.currentTerm = req.Term
		rn.state = StateFollower
		rn.votedFor = ""
		_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
	}

	rn.leaderID = req.LeaderId
	rn.resetElectionTimeout()

	// 2. PrevLogIndex check
	if req.PrevLogIndex >= uint64(len(rn.log)) || rn.log[req.PrevLogIndex].Term != req.PrevLogTerm {
		return res, nil
	}

	// 3. Append new entries / truncate conflicting
	for _, entry := range req.Entries {
		if entry.Index < uint64(len(rn.log)) {
			// Check conflict
			if rn.log[entry.Index].Term != entry.Term {
				rn.log = rn.log[:entry.Index] // Truncate
			} else {
				continue // Entry already exists and matches
			}
		}

		// Append entry
		rn.log = append(rn.log, entry)
		_ = rn.wal.WriteEntry(&storage.LogEntry{
			Index: entry.Index,
			Term:  entry.Term,
			Data:  entry.Data,
		})
	}

	// 4. Update commitIndex
	if req.LeaderCommit > rn.commitIndex {
		lastNewIndex := uint64(len(rn.log) - 1)
		if req.LeaderCommit < lastNewIndex {
			rn.commitIndex = req.LeaderCommit
		} else {
			rn.commitIndex = lastNewIndex
		}
		rn.triggerApply()
	}

	res.Success = true
	res.Term = rn.currentTerm
	res.MatchIndex = uint64(len(rn.log) - 1)
	return res, nil
}

// GetState returns the current node state (Term, Leader, State).
func (rn *RaftNode) GetNodeState() (uint64, string, NodeState) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.currentTerm, rn.leaderID, rn.state
}

// MockPartition activates or deactivates connection simulating network partition.
func (rn *RaftNode) MockPartition(peerID string, active bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.activeNodes[peerID] = active
}

// TakeSnapshot compacts Raft logs and saves the current KV state machine to disk.
func (rn *RaftNode) TakeSnapshot() error {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.lastApplied <= rn.snapshotIndex {
		return nil // Nothing new to snapshot
	}

	snapIdx := rn.lastApplied
	snapTerm := rn.log[snapIdx].Term
	state := rn.kvEngine.GetState()

	snapDir := filepath.Dir(rn.walPath)
	_, err := snapshot.SaveSnapshot(snapDir, snapIdx, snapTerm, state)
	if err != nil {
		return err
	}

	rn.snapshotIndex = snapIdx
	rn.snapshotTerm = snapTerm

	// Truncate in-memory log: keep entries after snapIdx, discard <= snapIdx
	newLog := make([]*pb.LogEntry, len(rn.log))
	newLog[snapIdx] = &pb.LogEntry{Index: snapIdx, Term: snapTerm}
	for i := snapIdx + 1; i < uint64(len(rn.log)); i++ {
		newLog[i] = rn.log[i]
	}
	rn.log = newLog

	// Reset WAL and write status
	_ = rn.wal.Reset()
	_ = rn.wal.WriteSnapshotMarker(snapIdx, snapTerm)
	_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)

	// Write remaining uncompacted log entries back to WAL
	for i := snapIdx + 1; i < uint64(len(rn.log)); i++ {
		if rn.log[i] != nil {
			_ = rn.wal.WriteEntry(&storage.LogEntry{
				Index: rn.log[i].Index,
				Term:  rn.log[i].Term,
				Data:  rn.log[i].Data,
			})
		}
	}

	return nil
}

// InstallSnapshot implementation.
func (rn *RaftNode) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	res := &pb.InstallSnapshotResponse{Term: rn.currentTerm}

	// 1. Term check
	if req.Term < rn.currentTerm {
		return res, nil
	}

	if req.Term > rn.currentTerm {
		rn.currentTerm = req.Term
		rn.state = StateFollower
		rn.votedFor = ""
		_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)
	}

	rn.leaderID = req.LeaderId
	rn.resetElectionTimeout()

	// 2. Index check: skip if we already have a newer snapshot
	if req.LastIncludedIndex <= rn.snapshotIndex {
		return res, nil
	}

	// Parse state
	var state map[string]string
	if err := json.Unmarshal(req.Data, &state); err != nil {
		return nil, err
	}

	// Save snapshot to disk
	snapDir := filepath.Dir(rn.walPath)
	_, err := snapshot.SaveSnapshot(snapDir, req.LastIncludedIndex, req.LastIncludedTerm, state)
	if err != nil {
		return nil, err
	}

	// Apply snapshot state to KV engine
	_ = rn.kvEngine.SetState(state)

	rn.snapshotIndex = req.LastIncludedIndex
	rn.snapshotTerm = req.LastIncludedTerm
	rn.commitIndex = req.LastIncludedIndex
	rn.lastApplied = req.LastIncludedIndex

	// Reinitialize log with snapshot index sentinel
	rn.log = make([]*pb.LogEntry, 0)
	for uint64(len(rn.log)) <= req.LastIncludedIndex {
		rn.log = append(rn.log, nil)
	}
	rn.log[req.LastIncludedIndex] = &pb.LogEntry{
		Index: req.LastIncludedIndex,
		Term:  req.LastIncludedTerm,
	}

	// Reset WAL and persist markers
	_ = rn.wal.Reset()
	_ = rn.wal.WriteSnapshotMarker(req.LastIncludedIndex, req.LastIncludedTerm)
	_ = rn.wal.WriteState(rn.currentTerm, rn.votedFor)

	res.Term = rn.currentTerm
	rn.updateMetrics()
	return res, nil
}

// updateMetrics updates the prometheus metrics with current node state.
func (rn *RaftNode) updateMetrics() {
	metrics.NodeRole.Set(float64(rn.state))
	metrics.CurrentTerm.Set(float64(rn.currentTerm))
	metrics.CommitIndex.Set(float64(rn.commitIndex))
	metrics.LastApplied.Set(float64(rn.lastApplied))
}

