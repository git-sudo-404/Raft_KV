package raft

import (
	"context"

	"github.com/git-sudo-404/Raft_KV/proto"
)

func (node *RaftNode) RequestVote(ctx context.Context, req *proto.RequestVoteRequest) (*proto.RequestVoteResponse, error) {
	node.mu.Lock()
	defer node.mu.Unlock()

	resp := &proto.RequestVoteResponse{
		Term:        node.currentTerm,
		VoteGranted: false,
	}

	if req.Term < node.currentTerm {
		return resp, nil
	}

	if req.Term > node.currentTerm {
		node.currentTerm = req.Term
		resp.Term = node.currentTerm
		node.votedFor = ""
		node.role = Follower
		_ = node.savePersistentState() // PERSIST
	}

	followerLastLogIndex, followerLastLogTerm := node.getLastLogIndexAndTerm()

	if req.LastLogTerm < followerLastLogTerm {
		return resp, nil
	}
	if req.LastLogTerm == followerLastLogTerm && req.LastLogIndex < followerLastLogIndex {
		return resp, nil
	}

	if node.votedFor == "" || node.votedFor == req.CandidateId {
		node.votedFor = req.CandidateId
		resp.VoteGranted = true
		_ = node.savePersistentState() // PERSIST

		select {
		case node.resetTimerChan <- struct{}{}:
		default:
		}
	}

	return resp, nil
}

func (node *RaftNode) AppendEntries(ctx context.Context, req *proto.AppendEntriesRequest) (*proto.AppendEntriesResponse, error) {
	node.mu.Lock()
	defer node.mu.Unlock()

	resp := &proto.AppendEntriesResponse{
		Term:    node.currentTerm,
		Success: false,
	}

	if req.Term < node.currentTerm {
		return resp, nil
	}

	node.leaderId = req.LeaderId

	select {
	case node.resetTimerChan <- struct{}{}:
	default:
	}

	if req.Term > node.currentTerm {
		node.role = Follower
		node.currentTerm = req.Term
		node.votedFor = ""
		resp.Term = node.currentTerm
		_ = node.savePersistentState() // PERSIST
	}

	if req.PrevLogIndex > 0 {
		if req.PrevLogIndex < node.lastIncludedIndex {
			// Fast return; leader needs to step back
			return resp, nil
		}
		if req.PrevLogIndex > node.lastIncludedIndex+uint64(len(node.log)) {
			return resp, nil
		}
		if node.getLogTerm(req.PrevLogIndex) != req.PrevLogTerm {
			return resp, nil
		}
	}

	if len(req.Entries) > 0 {
		sliceIdx := req.PrevLogIndex - node.lastIncludedIndex
		if sliceIdx <= uint64(len(node.log)) {
			afterDeletionLog := node.log[:sliceIdx]
			afterDeletionLog = append(afterDeletionLog, req.Entries...)
			node.log = afterDeletionLog
			_ = node.savePersistentState() // PERSIST
		}
	}

	if req.LeaderCommit > node.commitIndex {
		lastIdx, _ := node.getLastLogIndexAndTerm()
		if req.LeaderCommit < lastIdx {
			node.commitIndex = req.LeaderCommit
		} else {
			node.commitIndex = lastIdx
		}
	}

	resp.Success = true
	return resp, nil
}
