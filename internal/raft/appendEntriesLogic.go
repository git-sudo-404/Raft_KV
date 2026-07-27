package raft

import (
	"context"
	"time"

	"github.com/git-sudo-404/Raft_KV/proto"
)

func (node *RaftNode) handlePeerClientAppendEntries(peer *PeerClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	node.mu.Lock()
	var prevLogIndex uint64 = 0
	var prevLogTerm uint64 = 0

	if node.nextIndex[peer.ID] > 1 {
		prevLogIndex = uint64(node.nextIndex[peer.ID] - 1)
		prevLogTerm = uint64(node.log[prevLogIndex-1].Term)
	}

	appentEntriesRequest := &proto.AppendEntriesRequest{
		Term:         node.currentTerm,
		LeaderId:     node.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      node.log[prevLogIndex:],
		LeaderCommit: node.commitIndex,
	}
	node.mu.Unlock()

	resp, err := peer.Client.AppendEntries(ctx, appentEntriesRequest)
	if err != nil {
		return
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if resp.Term >= node.currentTerm {
		node.role = Follower
		node.currentTerm = resp.Term
		node.votedFor = ""
		_ = node.savePersistentState() // PERSIST: Term and VotedFor updated
		return
	}

	if !resp.Success {
		node.nextIndex[peer.ID] = node.nextIndex[peer.ID] - 1
	} else {
		matchVal := int(appentEntriesRequest.PrevLogIndex) + len(appentEntriesRequest.Entries)
		if matchVal > node.matchIndex[peer.ID] {
			node.matchIndex[peer.ID] = matchVal
		}
		node.nextIndex[peer.ID] = node.matchIndex[peer.ID] + 1
		node.tryAdvanceCommitIndex()
	}
}

func (node *RaftNode) StartAppendEntries() {
	for _, peer := range node.peers {
		go node.handlePeerClientAppendEntries(peer)
	}
}

func (node *RaftNode) startAppenEntriesHeartBeat() {
	for {
		node.mu.Lock()
		role := node.role
		node.mu.Unlock()

		if role != Leader {
			return
		}

		heartbeatTimeout := time.Duration(50 * time.Millisecond)
		node.StartAppendEntries()
		time.Sleep(heartbeatTimeout)
	}
}

func (node *RaftNode) PollNodeRoleChangeToLeader() {
	for {
		select {
		case <-node.leaderChan:
			go node.startAppenEntriesHeartBeat()
		}
	}
}
