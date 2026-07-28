package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"github.com/git-sudo-404/Raft_KV/proto" 
)

type PersistentState struct {
	CurrentTerm       uint64            `json:"current_term"`
	VotedFor          string            `json:"voted_for"`
	Log               []json.RawMessage `json:"log"`
	LastIncludedIndex uint64            `json:"last_included_index"`
	LastIncludedTerm  uint64            `json:"last_included_term"`
	Snapshot          []byte            `json:"snapshot"`
}

func (n *RaftNode) persistPath() string {
	_ = os.MkdirAll("raft_data", 0755)
	return filepath.Join("raft_data", fmt.Sprintf("node_%v.json", n.id))
}

func (n *RaftNode) savePersistentState() error {
	logData, err := json.Marshal(n.log)
	if err != nil {
		return err
	}

	var rawLog []json.RawMessage
	if err := json.Unmarshal(logData, &rawLog); err != nil {
		return err
	}

	// Capture state machine
	n.KVMutex.Lock()
	kvData, _ := json.Marshal(n.KVStore)
	n.KVMutex.Unlock()

	state := PersistentState{
		CurrentTerm:       n.currentTerm,
		VotedFor:          n.votedFor,
		Log:               rawLog,
		LastIncludedIndex: n.lastIncludedIndex,
		LastIncludedTerm:  n.lastIncludedTerm,
		Snapshot:          kvData,
	}

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	path := n.persistPath()
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return err
	}

	return os.Rename(tmpPath, path)
}

func (n *RaftNode) loadPersistentState() error {
	path := n.persistPath()
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	n.currentTerm = state.CurrentTerm
	n.votedFor = state.VotedFor
	n.lastIncludedIndex = state.LastIncludedIndex
	n.lastIncludedTerm = state.LastIncludedTerm

	if len(state.Log) > 0 {
		logData, err := json.Marshal(state.Log)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(logData, &n.log); err != nil {
			return err
		}
	} else {
		n.log = make([]*proto.LogEntry, 0)
	}

	// Restore snapshot into KVStore if it exists
	if len(state.Snapshot) > 0 {
		n.KVMutex.Lock()
		_ = json.Unmarshal(state.Snapshot, &n.KVStore)
		n.KVMutex.Unlock()

		// Catch up pointers
		n.lastApplied = n.lastIncludedIndex
		n.commitIndex = n.lastIncludedIndex
	}

	return nil
}
