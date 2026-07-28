package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/git-sudo-404/Raft_KV/proto"
)

func (node *RaftNode) Execute(ctx context.Context, req *proto.ClientRequest) (*proto.ClientResponse, error) {
	node.mu.Lock()

	if node.role != Leader {
		leaderID := node.leaderId
		node.mu.Unlock()
		return &proto.ClientResponse{
			Success:      false,
			LeaderId:     leaderID,
			ErrorMessage: "node is not the leader",
		}, nil
	}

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

	// Calculate absolute index using sliding window
	targetIndex := node.lastIncludedIndex + uint64(len(node.log)+1)
	entry := &proto.LogEntry{
		Term:    node.currentTerm,
		Index:   targetIndex,
		Command: cmdBytes,
	}
	node.log = append(node.log, entry)

	_ = node.savePersistentState()
	node.mu.Unlock()

	go node.StartAppendEntries()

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

func (node *RaftNode) Get(ctx context.Context, req *proto.GetRequest) (*proto.GetResponse, error) {
	node.mu.Lock()
	if node.role != Leader {
		leaderID := node.leaderId
		node.mu.Unlock()
		return &proto.GetResponse{
			Success:      false,
			LeaderId:     leaderID,
			ErrorMessage: "node is not the leader",
		}, nil
	}
	node.mu.Unlock()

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
