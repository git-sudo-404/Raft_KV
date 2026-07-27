package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type PersistentState struct {
	CurrentTerm uint64            `json:"current_term"`
	VotedFor    string            `json:"voted_for"`
	Log         []json.RawMessage `json:"log"`
}

func (n *RaftNode) persistPath() string {
	_ = os.MkdirAll("raft_data", 0755)
	return filepath.Join("raft_data", fmt.Sprintf("node_%v.json", n.id))
}

func (n *RaftNode) savePersistentState() error {
	// LOCK REMOVED: Caller is expected to hold n.mu.Lock()

	logData, err := json.Marshal(n.log)
	if err != nil {
		return err
	}

	var rawLog []json.RawMessage
	if err := json.Unmarshal(logData, &rawLog); err != nil {
		return err
	}

	state := PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         rawLog,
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
	// LOCK REMOVED: Caller is expected to hold n.mu.Lock() (or be initializing)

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

	if len(state.Log) > 0 {
		logData, err := json.Marshal(state.Log)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(logData, &n.log); err != nil {
			return err
		}
	} else {
		n.log = nil
	}

	return nil
}
