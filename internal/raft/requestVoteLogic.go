package raft

import (
	"context"
	"time"

	"github.com/git-sudo-404/Raft_KV/proto"
)

func (node *RaftNode) handlePeerClientRequestVote(peer *PeerClient, votes *int, requestVoteRequest *proto.RequestVoteRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	resp, err := peer.client.RequestVote(ctx, requestVoteRequest)
	if err != nil {
		return
	}

	node.mu.Lock()
	defer node.mu.Unlock()
	if resp.Term > node.currentTerm {
		node.role = Follower
		node.currentTerm = resp.Term
		node.votedFor = ""

		// Wake up the event loop as the node steps down from the Leader role
		select {
		case node.resetTimerChan <- struct{}{}:
		default:
		}
		return
	}

	if resp.VoteGranted && resp.Term == node.currentTerm {
		*votes += 1

		// peers does not include the current node, so total nodes = len(peers) + 1
		totalNodes := len(node.peers) + 1
		if *votes > totalNodes/2 && node.role == Candidate {
			node.role = Leader

			// Trigger the appendEntries heartbeat loop
			select {
			case node.leaderChan <- struct{}{}:
			default:
			}

			// Make the volatile maps to store nextIndex & matchIndex
			node.nextIndex = make(map[string]int)
			node.matchIndex = make(map[string]int)

			lastLogIndex, _ := node.getLastLogIndexAndTerm()

			for _, p := range node.peers {
				node.nextIndex[p.id] = int(lastLogIndex + 1)
			}
		}
	}
}

func (node *RaftNode) startElection() {
	node.mu.Lock()
	node.role = Candidate
	node.currentTerm += 1
	node.votedFor = node.id

	lastLogIndex, lastLogTerm := node.getLastLogIndexAndTerm()
	votes := 1 // starts at 1 accounting for self

	requestVoteRequest := &proto.RequestVoteRequest{
		Term:         node.currentTerm,
		CandidateId:  node.id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	for _, peer := range node.peers {
		go node.handlePeerClientRequestVote(peer, &votes, requestVoteRequest)
	}
	node.mu.Unlock()
}

func (node *RaftNode) runElectionTimer() {
	for {
		node.mu.Lock()
		role := node.role
		node.mu.Unlock()

		if role == Leader {
			<-node.resetTimerChan // Blocks with 0% CPU usage while Leader
			continue
		}

		electionTimeout := getRandomElectionTimeout()
		electionTimer := time.NewTimer(electionTimeout)

		select {
		case <-electionTimer.C:
			node.mu.Lock()
			currentRole := node.role
			node.mu.Unlock()

			if currentRole != Leader {
				node.startElection()
			}

		case <-node.resetTimerChan:
			if !electionTimer.Stop() {
				select {
				case <-electionTimer.C:
				default:
				}
			}
		}
	}
}
