//NOTE: This file holds the implementation of all the logics involved in raft

package raft

import (
	"context"
	"github.com/git-sudo-404/Raft_KV/proto"
	"sort"
	"time"
)

func (node *RaftNode) handlePeerClientRequestVote(peer PeerClient, votes *int, requestVoteRequest *proto.RequestVoteRequest) {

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

			// trigger the appendEntries
			select {
			case node.leaderChan <- struct{}{}:
			default:
			}

			// make the volatile maps to store the nextIndex & matchIndex
			node.nextIndex = make(map[string]int)
			node.matchIndex = make(map[string]int)

			lastLogIndex, _ := node.getLastLogIndexAndTerm()

			for _, peer := range node.peers {
				node.nextIndex[peer.id] = int(lastLogIndex + 1) //NOTE: the leader should send the index of the next Log entry to be appended
			}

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
		go node.handlePeerClientRequestVote(peer, &votes, requestVoteRequest)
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

// heartbeats
// 1. startHeartBeat
// 2. need a function that always polls n listens whether the node's role is changed to Leader or not

func (node *RaftNode) tryAdvanceCommitIndex() {
	lastLogIndex, _ := node.getLastLogIndexAndTerm()

	// Include the leader + ALL peers (defaulting to 0 if not yet tracked in matchIndex)
	matchIndexList := make([]int, 0, len(node.peers)+1)
	matchIndexList = append(matchIndexList, int(lastLogIndex)) // Leader's own matchIndex

	for _, peer := range node.peers {
		if idx, exists := node.matchIndex[peer.id]; exists {
			matchIndexList = append(matchIndexList, idx)
		} else {
			matchIndexList = append(matchIndexList, 0) // Untracked peer has an effective matchIndex of 0
		}
	}

	// Sort the matchIndexList in descending order
	sort.Slice(matchIndexList, func(i, j int) bool {
		return matchIndexList[i] > matchIndexList[j]
	})

	// Find the median of the matchIndexList (guaranteed majority index)
	medianMatchIndex := matchIndexList[len(matchIndexList)/2]

	// Guard against medianMatchIndex == 0 (to prevent -1 slice panic) and ensure it's higher than current commitIndex
	if medianMatchIndex > 0 && medianMatchIndex > int(node.commitIndex) {
		// Raft safety rule: leaders can only commit entries from their current term by counting replicas
		if node.log[medianMatchIndex-1].Term == node.currentTerm {
			node.commitIndex = uint64(medianMatchIndex)
		}
	}
}

func (node *RaftNode) handlePeerClientAppendEntries(peer *PeerClient) {

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	node.mu.Lock()
	var prevLogIndex uint64 = 0
	var prevLogTerm uint64 = 0

	if node.nextIndex[peer.id] > 1 {
		prevLogIndex = uint64(node.nextIndex[peer.id] - 1)
		prevLogTerm = uint64(node.log[prevLogIndex-1].Term) // raft uses 1-based index , but Go uses 0-based index
	}

	appentEntriesRequest := &proto.AppendEntriesRequest{
		Term:         node.currentTerm,
		LeaderId:     node.id,
		PrevLogIndex: prevLogIndex, //NOTE: here's it's the raft's index , not the index in the node.log array , and the raft index is the size of the log
		PrevLogTerm:  prevLogTerm,
		Entries:      node.log[prevLogIndex:],
		LeaderCommit: node.commitIndex,
	}
	node.mu.Unlock()

	resp, err := peer.AppendEntries(ctx, appentEntriesRequest)

	if err != nil {
		return
	}

	// first check whether the leader is lagging or not

	node.mu.Lock()
	defer node.mu.Unlock()

	if resp.Term >= node.currentTerm {
		node.role = Follower
		node.currentTerm = resp.Term
		node.votedFor = ""
		return
	}

	if !resp.Success {
		node.nextIndex[peer.id] = node.nextIndex[peer.id] - 1
	} else {
		to_add := int(appentEntriesRequest.PrevLogIndex) + len(appentEntriesRequest.Entries)
		if to_add > node.matchIndex[peer.id] {
			node.matchIndex[peer.id] = to_add
		}
		node.nextIndex[peer.id] = node.matchIndex[peer.id] + 1
		node.tryAdvanceCommitIndex()
	}

}

func (node *RaftNode) startAppendEntries() {

	for _, peer := range node.peers {
		go node.handlePeerClientAppendEntries(peer)
	}

}

func (node *RaftNode) startAppenEntriesHeartBeat() {
	// while the node.role = Leader , this go routine should call the AppendEntries RPC every say 50 - 100 ms
	for {

		node.mu.Lock()
		role := node.role
		node.mu.Unlock()

		if role != Leader {
			return
		}

		heartbeatTimeout := time.Duration(50 * time.Millisecond)
		node.startAppendEntries()
		time.Sleep(heartbeatTimeout)

	}
}

func (node *RaftNode) pollNodeRoleChangeToLeader() {
	for {
		select {
		case <-node.leaderChan:
			node.startAppenEntriesHeartBeat()
		}
	}
}
