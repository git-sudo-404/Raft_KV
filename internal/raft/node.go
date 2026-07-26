//NOTE: This file holds the implementations for the server states , constructor function , and the main event looo

package raft

import (
	"github.com/git-sudo-404/Raft_KV/proto"
	"sync"
)

type Role int

const (
	Follower  Role = 1
	Candidate Role = 2
	Leader    Role = 3
)

type PeerClient struct {
	id     string
	addr   string
	client proto.RaftClient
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

	// maps to store the follower node's log indices
	nextIndex  map[string]int
	matchIndex map[string]int
}

// NewRaftNode initializes and returns a new Raft node starting as a Follower.

func NewRaftNode() *RaftNode {
	return &RaftNode{
		role:           Follower,
		currentTerm:    0,
		votedFor:       "",
		log:            make([]*proto.LogEntry, 0),
		peers:          peers, // this one comes from the main.go
		resetTimerChan: make(chan struct{}, 1),
		leaderChan:     make(chan struct{}, 1),
	}
}

func (node *RaftNode) getLastLogIndexAndTerm() (uint64, uint64) {

	if len(node.log) == 0 {
		return 0, 0
	}

	var lastLogIndex = uint64(len(node.log))        // Raft index 1-based
	var lastLogTerm = node.log[lastLogIndex-1].Term // Go index is 0 - based

	return lastLogIndex, lastLogTerm

}
