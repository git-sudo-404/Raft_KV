//NOTE: This file holds the implementation of all the logics involved in raft

package raft

import (
	"context"
	"github.com/git-sudo-404/Raft_KV/proto"
	"time"
)

func (node *RaftNode) handlePeerClient(peer PeerClient, votes *int, requestVoteRequest *proto.RequestVoteRequest) {

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	resp, err := peer.RequestVote(ctx, requestVoteRequest)

	if err != nil {
		return
	}

	node.mu.Lock()
	defer node.mu.Unlock()
	if resp.Term > node.currentTerm {

		node.role = Follower
		node.currentTerm = resp.Term
		node.votedFor = ""

		//NOTE: wake up the event loop as the node steps down from the Leader role

		select {
		case node.resetTimerChan <- struct{}{}:
		default:
		}

		return
	}

	if resp.VoteGranted && resp.Term == node.currentTerm {
		*votes += 1

		// peers does not include the current node , so total nodes = len(peers) + 1
		totalNodes := len(node.peers) + 1
		if *votes > totalNodes/2 && node.role == Candidate {
			node.role = Leader
			// start heartbeat routine here
		}

	}

}

func (node *RaftNode) startElection() {

	// Lock the mutex & update the node's states
	node.mu.Lock()
	node.role = Candidate
	node.currentTerm += 1
	node.votedFor = node.id

	lastLogIndex, lastLogTerm := node.getLastLogIndexAndTerm()

	votes := 1 // starts at 1 accounting for self votedFor

	requestVoteRequest := &proto.RequestVoteRequest{
		Term:         node.currentTerm,
		CandidateId:  node.id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	// Now for every node in the peers , send out a requestVote RPC
	for _, peer := range node.peers {
		go node.handlePeerClient(peer, &votes, requestVoteRequest)
	}
	node.mu.Unlock()

}

func (node *RaftNode) runElectionTimer() {
	for { // event loop

		//NOTE: If the node is a leader then it should'nt be running this loop

		node.mu.Lock()
		role := node.role
		node.mu.Unlock()

		if role == Leader {
			<-node.resetTimerChan // blocks with 0% CPU usage as long as the node is the Leader
			continue
		}

		electionTimeout := getRandomElectionTimeout()
		electionTimer := time.NewTimer(electionTimeout)

		select {
		case <-electionTimer.C: // this means when the timer timesout , it internally has a channel(C) , to it adds the timestamp

			node.mu.Lock()
			role := node.role
			node.mu.Unlock()

			if role != Leader {
				node.startElection()
			}

		case <-node.resetTimerChan: // someone added a struct{}{} to this channel , so reset the election timer

			if !electionTimer.Stop() { //NOTE: we need to drain the channel in case the timer ran out at the exact time the heartbeat came in , else there's no need to drain the channel since there's nothing added in it already
				select {
				case <-electionTimer.C:
				default:
				}
			}

		}

	}
}
