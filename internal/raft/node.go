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

type RaftNode struct {
	proto.UnimplementedConsensusServer // this has nothing to do with the raft consensus , this is just grpc implementation fallback , when we forget to implement say our RequestVote , instead of crashing or panicking it just throws an error.

	mu sync.Mutex

	// Persistent state on all servers

	currentTerm uint64
	votedFor    string
	log         []*proto.LogEntry

	// Volatile state on all servers
	role        Role
	commitIndex uint64
	lastApplied uint64
}

// NewRaftNode initializes and returns a new Raft node starting as a Follower.

func NewRaftNode() *RaftNode {
	return &RaftNode{
		role:        Follower,
		currentTerm: 0,
		votedFor:    "",
		log:         make([]*proto.LogEntry, 0),
	}
}
