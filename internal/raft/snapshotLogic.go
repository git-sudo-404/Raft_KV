package raft

import (
	"context"
	"encoding/json"
	"time"

	"github.com/git-sudo-404/Raft_KV/proto"
)

// takeSnapshot creates a snapshot of the current state machine and discards old log entries.
func (node *RaftNode) takeSnapshot() {
	appliedIndex := node.lastApplied
	if appliedIndex <= node.lastIncludedIndex {
		return
	}

	appliedTerm := node.getLogTerm(appliedIndex)
	sliceIdx := appliedIndex - node.lastIncludedIndex

	// Create a new trimmed log
	newLog := make([]*proto.LogEntry, len(node.log[sliceIdx:]))
	copy(newLog, node.log[sliceIdx:])
	node.log = newLog

	node.lastIncludedIndex = appliedIndex
	node.lastIncludedTerm = appliedTerm

	_ = node.savePersistentState() // PERSIST: state machine is serialized within here
}

// sendInstallSnapshot is called by the leader when it needs to send compacted logs to a follower.
func (node *RaftNode) sendInstallSnapshot(peer *PeerClient) {
	node.mu.Lock()
	if node.role != Leader {
		node.mu.Unlock()
		return
	}

	node.KVMutex.Lock()
	kvData, _ := json.Marshal(node.KVStore)
	node.KVMutex.Unlock()

	req := &proto.InstallSnapshotRequest{
		Term:              node.currentTerm,
		LeaderId:          node.id,
		LastIncludedIndex: node.lastIncludedIndex,
		LastIncludedTerm:  node.lastIncludedTerm,
		Data:              kvData,
	}
	node.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	resp, err := peer.Client.InstallSnapshot(ctx, req)
	if err != nil {
		return
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if resp.Term > node.currentTerm {
		node.role = Follower
		node.currentTerm = resp.Term
		node.votedFor = ""
		_ = node.savePersistentState()
		return
	}

	if node.matchIndex[peer.ID] < int(req.LastIncludedIndex) {
		node.matchIndex[peer.ID] = int(req.LastIncludedIndex)
	}
	node.nextIndex[peer.ID] = node.matchIndex[peer.ID] + 1
}

// InstallSnapshot handles incoming RPCs from the leader to force an installation of a snapshot.
func (node *RaftNode) InstallSnapshot(ctx context.Context, req *proto.InstallSnapshotRequest) (*proto.InstallSnapshotResponse, error) {
	node.mu.Lock()
	defer node.mu.Unlock()

	resp := &proto.InstallSnapshotResponse{Term: node.currentTerm}

	if req.Term < node.currentTerm {
		return resp, nil
	}

	if req.Term > node.currentTerm {
		node.role = Follower
		node.currentTerm = req.Term
		node.votedFor = ""
		resp.Term = node.currentTerm
		_ = node.savePersistentState()
	}

	select {
	case node.resetTimerChan <- struct{}{}:
	default:
	}

	if req.LastIncludedIndex <= node.lastIncludedIndex {
		return resp, nil
	}

	// Determine if the snapshot contains new information. If we have entries beyond the snapshot, retain them.
	if req.LastIncludedIndex <= node.lastIncludedIndex+uint64(len(node.log)) {
		if node.getLogTerm(req.LastIncludedIndex) == req.LastIncludedTerm {
			sliceIdx := req.LastIncludedIndex - node.lastIncludedIndex
			node.log = node.log[sliceIdx:]
		} else {
			node.log = make([]*proto.LogEntry, 0)
		}
	} else {
		node.log = make([]*proto.LogEntry, 0)
	}

	node.lastIncludedIndex = req.LastIncludedIndex
	node.lastIncludedTerm = req.LastIncludedTerm
	node.lastApplied = req.LastIncludedIndex

	if req.LastIncludedIndex > node.commitIndex {
		node.commitIndex = req.LastIncludedIndex
	}

	// Restore State Machine
	node.KVMutex.Lock()
	var newKV map[string]string
	_ = json.Unmarshal(req.Data, &newKV)
	if newKV != nil {
		node.KVStore = newKV
	}
	node.KVMutex.Unlock()

	_ = node.savePersistentState() // PERSIST
	return resp, nil
}
