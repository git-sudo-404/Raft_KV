package raft

import (
	"encoding/json"
	"log"
	"sort"

	"github.com/git-sudo-404/Raft_KV/proto"
)

// ClientCommand defines the structure for client operations packed into LogEntry.Command
type ClientCommand struct {
	Op    string `json:"op"` // e.g., "SET" or "DELETE"
	Key   string `json:"key"`
	Value string `json:"value"` // optional for DELETE
}

func (node *RaftNode) tryAdvanceCommitIndex() {
	lastLogIndex, _ := node.getLastLogIndexAndTerm()

	matchIndexList := make([]int, 0, len(node.peers)+1)
	matchIndexList = append(matchIndexList, int(lastLogIndex))

	for _, peer := range node.peers {
		if idx, exists := node.matchIndex[peer.ID]; exists {
			matchIndexList = append(matchIndexList, idx)
		} else {
			matchIndexList = append(matchIndexList, 0)
		}
	}

	sort.Slice(matchIndexList, func(i, j int) bool {
		return matchIndexList[i] > matchIndexList[j]
	})

	medianMatchIndex := matchIndexList[len(matchIndexList)/2]

	if medianMatchIndex > 0 && medianMatchIndex > int(node.commitIndex) {
		if node.log[medianMatchIndex-1].Term == node.currentTerm {
			node.commitIndex = uint64(medianMatchIndex)

			// Trigger the state machine worker to apply newly committed entries
			select {
			case node.commitChan <- struct{}{}:
			default:
			}
		}
	}
}

func (node *RaftNode) StartApplying() {
	for {
		select {
		case <-node.commitChan:
			node.mu.Lock()
			if node.commitIndex > node.lastApplied {
				node.KVMutex.Lock()
				for i := node.lastApplied + 1; i <= node.commitIndex; i++ {
					node.processCommand(node.log[i-1])
					node.lastApplied = i
				}
				node.KVMutex.Unlock()
			}
			node.mu.Unlock()
		}
	}
}

func (node *RaftNode) processCommand(logEntry *proto.LogEntry) {
	if len(logEntry.Command) == 0 {
		return // Skip empty entries (like pure heartbeats)
	}

	var cmd ClientCommand
	err := json.Unmarshal(logEntry.Command, &cmd)
	if err != nil {
		log.Printf("Failed to deserialize command: %v\n", err)
		return
	}

	switch cmd.Op {
	case "SET":
		node.KVStore[cmd.Key] = cmd.Value
	case "DELETE":
		delete(node.KVStore, cmd.Key)
	default:
		log.Printf("Unknown command operation: %s\n", cmd.Op)
	}
}
