package raft

import (
	"log"
	"sync"

	"github.com/git-sudo-404/Raft_KV/proto"
)

type Role int

const (
	Follower  Role = 1
	Candidate Role = 2
	Leader    Role = 3
)

type PeerClient struct {
	ID     string
	Addr   string
	Client proto.RaftClient
}

type RaftNode struct {
	proto.UnimplementedRaftServer

	mu sync.Mutex

	id string

	// Persistent state on all servers
	currentTerm uint64
	votedFor    string
	log         []*proto.LogEntry

	// Snapshot metadata
	lastIncludedIndex uint64
	lastIncludedTerm  uint64

	// Volatile state on all servers
	role        Role
	commitIndex uint64
	lastApplied uint64
	leaderId    string

	peers          map[string]*PeerClient
	resetTimerChan chan struct{}
	leaderChan     chan struct{}
	commitChan     chan struct{}

	// Volatile state on leaders
	nextIndex  map[string]int
	matchIndex map[string]int

	// KV store (State Machine)
	KVStore map[string]string
	KVMutex sync.Mutex
}

// NewRaftNode initializes and returns a new Raft node starting as a Follower.
func NewRaftNode(id string, peers map[string]*PeerClient) *RaftNode {
	node := &RaftNode{
		id:                id,
		role:              Follower,
		currentTerm:       0,
		votedFor:          "",
		log:               make([]*proto.LogEntry, 0),
		lastIncludedIndex: 0,
		lastIncludedTerm:  0,
		peers:             peers,
		resetTimerChan:    make(chan struct{}, 1),
		leaderChan:        make(chan struct{}, 1),
		commitChan:        make(chan struct{}, 1),
		KVStore:           make(map[string]string),
	}

	if err := node.loadPersistentState(); err != nil {
		log.Printf("[Node %s] Failed to load persistent state: %v", id, err)
	}

	return node
}

// getLastLogIndexAndTerm calculates the logical end of the log accounting for snapshots.
func (node *RaftNode) getLastLogIndexAndTerm() (uint64, uint64) {
	if len(node.log) == 0 {
		return node.lastIncludedIndex, node.lastIncludedTerm
	}

	lastLogIndex := node.lastIncludedIndex + uint64(len(node.log))
	lastLogTerm := node.log[len(node.log)-1].Term
	return lastLogIndex, lastLogTerm
}

// getLogTerm returns the term for a specific logical index.
func (node *RaftNode) getLogTerm(index uint64) uint64 {
	if index == node.lastIncludedIndex {
		return node.lastIncludedTerm
	}
	if index > node.lastIncludedIndex && index <= node.lastIncludedIndex+uint64(len(node.log)) {
		return node.log[index-node.lastIncludedIndex-1].Term
	}
	return 0
}

// getLogSlice safely returns a slice of the log starting from logical startIndex.
func (node *RaftNode) getLogSlice(startIndex uint64) []*proto.LogEntry {
	if startIndex <= node.lastIncludedIndex {
		return node.log // Safety fallback
	}
	sliceStart := startIndex - node.lastIncludedIndex - 1
	if sliceStart >= uint64(len(node.log)) {
		return nil
	}
	return node.log[sliceStart:]
}
