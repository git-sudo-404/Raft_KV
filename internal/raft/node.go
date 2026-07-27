//NOTE: This file holds the implementations for the server states , constructor function , and the main event looo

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

	// Volatile state on all servers
	role        Role
	commitIndex uint64
	lastApplied uint64

	peers          map[string]*PeerClient
	resetTimerChan chan struct{} // election starts in case nothing was put in this channel for the electionTimeout amount of time
	leaderChan     chan struct{} // whenever smtng gets added to this chan , it means that the node has become a leader
	commitChan     chan struct{} // channel to trigger the applying process

	// maps to store the follower node's log indices
	nextIndex  map[string]int
	matchIndex map[string]int

	// KV store
	KVStore map[string]string
	KVMutex sync.Mutex
}

// NewRaftNode initializes and returns a new Raft node starting as a Follower.
func NewRaftNode(id string, peers map[string]*PeerClient) *RaftNode {
	node := &RaftNode{
		id:             id,
		role:           Follower,
		currentTerm:    0,
		votedFor:       "",
		log:            make([]*proto.LogEntry, 0),
		peers:          peers,
		resetTimerChan: make(chan struct{}, 1),
		leaderChan:     make(chan struct{}, 1),
		commitChan:     make(chan struct{}, 1),
		KVStore:        make(map[string]string),
	}

	// Load persistent state before joining the cluster
	if err := node.loadPersistentState(); err != nil {
		log.Printf("[Node %s] Failed to load persistent state: %v", id, err)
	}

	return node
}

func (node *RaftNode) getLastLogIndexAndTerm() (uint64, uint64) {
	if len(node.log) == 0 {
		return 0, 0
	}

	var lastLogIndex = uint64(len(node.log))        // Raft index 1-based
	var lastLogTerm = node.log[lastLogIndex-1].Term // Go index is 0 - based

	return lastLogIndex, lastLogTerm
}
