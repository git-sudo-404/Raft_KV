package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/git-sudo-404/Raft_KV/proto"
)

// Execute handles write operations (SET, DELETE) from clients.
func (node *RaftNode) Execute(ctx context.Context, req *proto.ClientRequest) (*proto.ClientResponse, error) {
	node.mu.Lock()

	// 1. Redirection check: Reject if this node is not the Leader
	if node.role != Leader {
		leaderID := node.leaderId // Return the actual tracked leader ID
		node.mu.Unlock()
		return &proto.ClientResponse{
			Success:      false,
			LeaderId:     leaderID,
			ErrorMessage: "node is not the leader",
		}, nil
	}

	// 2. Format client payload into JSON bytes
	cmd := ClientCommand{
		Op:    req.Op,
		Key:   req.Key,
		Value: req.Value,
	}
	cmdBytes, err := json.Marshal(cmd)
	if err != nil {
		node.mu.Unlock()
		return &proto.ClientResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("failed to serialize command: %v", err),
		}, nil
	}

	// 3. Append command to leader's log
	entry := &proto.LogEntry{
		Term:    node.currentTerm,
		Index:   uint64(len(node.log) + 1),
		Command: cmdBytes,
	}
	node.log = append(node.log, entry)
	targetIndex := entry.Index

	_ = node.savePersistentState()
	node.mu.Unlock()

	// 4. Trigger replication immediately across followers
	go node.StartAppendEntries()

	// 5. Wait for state machine to apply this entry (or timeout)
	timeout := time.After(3 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			return &proto.ClientResponse{
				Success:      false,
				ErrorMessage: "request timed out waiting for consensus",
			}, nil
		case <-ticker.C:
			node.mu.Lock()
			applied := node.lastApplied >= targetIndex
			node.mu.Unlock()

			if applied {
				return &proto.ClientResponse{
					Success: true,
				}, nil
			}
		}
	}
}

// Get handles read operations from clients.
func (node *RaftNode) Get(ctx context.Context, req *proto.GetRequest) (*proto.GetResponse, error) {
	node.mu.Lock()
	if node.role != Leader {
		leaderID := node.leaderId // Return the actual tracked leader ID
		node.mu.Unlock()
		return &proto.GetResponse{
			Success:      false,
			LeaderId:     leaderID,
			ErrorMessage: "node is not the leader",
		}, nil
	}
	node.mu.Unlock()

	// Direct read from local state machine KV store
	node.KVMutex.Lock()
	val, exists := node.KVStore[req.Key]
	node.KVMutex.Unlock()

	if !exists {
		return &proto.GetResponse{
			Success:      false,
			ErrorMessage: "key not found",
		}, nil
	}

	return &proto.GetResponse{
		Success: true,
		Value:   val,
	}, nil
}
