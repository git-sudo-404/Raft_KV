//NOTE: This file holds the gRPC server implementations

package raft

import (
	"context"

	"github.com/git-sudo-404/Raft_KV/proto"
)

//NOTE: RequestVote() will be run on the other nodes except the candidate node
//			The candidate node gets the results from all these nodes ... and the orchestration of these will be managed by another function say startElection().

func (node *RaftNode) RequestVote(ctx context.Context, req *proto.RequestVoteRequest) (*proto.RequestVoteResponse, error) {
	node.mu.Lock()
	defer node.mu.Unlock()

	resp := &proto.RequestVoteResponse{
		Term:        node.currentTerm,
		VoteGranted: false,
	}

	// 1.
	if req.Term < node.currentTerm {
		return resp, nil
	}

	// 2. MUST update term & step down if the candidate is found to be having a higher term than the follower ndoe
	if req.Term > node.currentTerm {
		node.currentTerm = req.Term
		resp.Term = node.currentTerm
		node.votedFor = ""
		node.role = Follower
		_ = node.savePersistentState() // PERSIST: Term and VotedFor updated
	}

	followerLastLogIndex, followerLastLogTerm := node.getLastLogIndexAndTerm()

	// 3.
	if req.LastLogTerm < followerLastLogTerm {
		return resp, nil
	}
	if req.LastLogTerm == followerLastLogTerm && req.LastLogIndex < followerLastLogIndex {
		return resp, nil
	}

	if node.votedFor == "" || node.votedFor == req.CandidateId {
		node.votedFor = req.CandidateId
		resp.VoteGranted = true
		_ = node.savePersistentState() // PERSIST: VotedFor updated

		select {
		case node.resetTimerChan <- struct{}{}:
		default:
		}

		return resp, nil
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

	select {
	case node.resetTimerChan <- struct{}{}:
	default:
	}

	// Step down logic , incase the AppendEntries() req has a higher term than the current node
	// applies to all roles, not just Leader/Candidate - a Follower on a stale term must adopt it too

	if req.Term > node.currentTerm {
		node.role = Follower
		node.currentTerm = req.Term
		node.votedFor = ""
		resp.Term = node.currentTerm
		_ = node.savePersistentState() // PERSIST: Term and VotedFor updated
	}

	if len(node.log) < int(req.PrevLogIndex) {
		return resp, nil
	}

	if req.PrevLogIndex > 0 && node.log[req.PrevLogIndex-1].Term != req.PrevLogTerm {
		return resp, nil
	}

	// truncate the log at the PrevLogIndex
	if len(req.Entries) > 0 {
		afterDeletionLog := node.log[:req.PrevLogIndex]
		afterDeletionLog = append(afterDeletionLog, req.Entries...)
		node.log = afterDeletionLog
		_ = node.savePersistentState() // PERSIST: Log updated
	}

	// commitIndex should always only move forward
	if req.LeaderCommit > node.commitIndex {
		newCommitIndex := min(int(req.LeaderCommit), len(node.log))
		node.commitIndex = uint64(newCommitIndex)
	}

	resp.Success = true
	return resp, nil
}
