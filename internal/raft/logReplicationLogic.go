package raft

import (
	"encoding/json"
	"log"
	"sort"

	"github.com/git-sudo-404/Raft_KV/proto"
)

type ClientCommand struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value"`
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
		if node.getLogTerm(uint64(medianMatchIndex)) == node.currentTerm {
			node.commitIndex = uint64(medianMatchIndex)

			select {
			case node.commitChan <- struct{}{}:
			default:
			}
		}
	}
}

func (node *RaftNode) StartApplying() {
	for {
		<-node.commitChan
		node.mu.Lock()
		if node.commitIndex > node.lastApplied {
			node.KVMutex.Lock()
			for i := node.lastApplied + 1; i <= node.commitIndex; i++ {
				// Only process if it's currently in the log (not snapshotted)
				if i > node.lastIncludedIndex {
					sliceIdx := i - node.lastIncludedIndex - 1
					node.processCommand(node.log[sliceIdx])
				}
				node.lastApplied = i
			}
			node.KVMutex.Unlock()
		}

		// Log Compaction Trigger: Truncate log when it gets large
		if len(node.log) > 100 {
			node.takeSnapshot()
		}
		node.mu.Unlock()
	}
}

func (node *RaftNode) processCommand(logEntry *proto.LogEntry) {
	if len(logEntry.Command) == 0 {
		return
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
