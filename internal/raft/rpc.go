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
