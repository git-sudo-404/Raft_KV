//NOTE: This file holds the gRPC server implementations

package raft

import (
	"context"
	"github.com/git-sudo-404/Raft_KV/proto"
)

//NOTE: RequestVote() will be run on the other nodes except the candidate node
//			The candidate node gets the results from all these nodes ... and the orchestration of these will be managed by another function say startElection().

func (node *RaftNode) RequestVote(ctx context.Context, req *proto.RequestVoteRequest) (*proto.RequestVoteResponse, error) {

	// mutexing locking the node state so that other go routines (say other RequestVote rpc's or the appendEntries don't do dirty reads n writes)
	node.mu.Lock()
	defer node.mu.Unlock()

	// a default response of rejecting the vote request
	resp := &proto.RequestVoteResponse{
		Term:        node.currentTerm,
		VoteGranted: false,
	}

	// reject the request if the candidate is requesting vote for an outdated term
	// NOTE: here we are accepting & processing if the candidate's requestVote term is equal to the node's current term in order to account for the retries

	// 1.
	if req.Term < node.currentTerm {
		return resp, nil // return a nil in the error field to communicate that the server correctly got the request n processed it without any netwrok failures or any crashes
	}

	// 2. MUST update term & step down if the candidate is found to be having a higher term than the follower ndoe
	if req.Term > node.currentTerm {
		node.currentTerm = req.Term
		// update the resp.term as well since it was earlier initialized with the node.currentTerm
		resp.Term = node.currentTerm
		node.votedFor = ""
		node.role = Follower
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

		// reset the election timer when we vote for someone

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

	// moved the election timer reset after the term check to avoid considering the AppendEntries() from stale leaders who come back after a network partition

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
	}

	if len(node.log) < int(req.PrevLogIndex) { // since raft's log index 0 means no log yet , and 1 means there's one log
		// so which means , raft's log index 1 -> Go's log index 0
		// basically , raft's logIndex represents the len
		return resp, nil
	}

	if req.PrevLogIndex > 0 && node.log[req.PrevLogIndex-1].Term != req.PrevLogTerm {
		// truncation will be handled when the logIndex matches correctly
		return resp, nil
	}

	// the above cases ensure the exising last log entry's logIndex & termNumber matches with the req

	// truncate the log at the PrevLogIndex to ensure that we don't append the entries again n again for the retries as well

	// also only truncate and append if there are new Entries , don't truncate for heartbeats anol

	if len(req.Entries) > 0 {
		afterDeletionLog := node.log[:req.PrevLogIndex]
		afterDeletionLog = append(afterDeletionLog, req.Entries...)
		node.log = afterDeletionLog
	}

	// commitIndex should always only move forward
	if req.LeaderCommit > node.commitIndex {
		newCommitIndex := min(int(req.LeaderCommit), len(node.log))
		node.commitIndex = uint64(newCommitIndex)
	}

	resp.Success = true

	return resp, nil

}
