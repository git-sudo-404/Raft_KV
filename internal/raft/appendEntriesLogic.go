package raft

import (
	"context"
	"time"

	"github.com/git-sudo-404/Raft_KV/proto"
)

func (node *RaftNode) handlePeerClientAppendEntries(peer *PeerClient) {
	node.mu.Lock()

	nextIdx := node.nextIndex[peer.ID]

	// If the required log is already compacted, send the snapshot instead
	if nextIdx <= int(node.lastIncludedIndex) {
		node.mu.Unlock()
		node.sendInstallSnapshot(peer)
		return
	}

	var prevLogIndex uint64 = 0
	var prevLogTerm uint64 = 0

	if nextIdx > 1 {
		prevLogIndex = uint64(nextIdx - 1)
		prevLogTerm = node.getLogTerm(prevLogIndex)
	}

	entries := node.getLogSlice(uint64(nextIdx))

	appentEntriesRequest := &proto.AppendEntriesRequest{
		Term:         node.currentTerm,
		LeaderId:     node.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: node.commitIndex,
	}
	node.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	resp, err := peer.Client.AppendEntries(ctx, appentEntriesRequest)
	if err != nil {
		return
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if resp.Term > node.currentTerm {
		node.role = Follower
		node.currentTerm = resp.Term
		node.votedFor = ""
		_ = node.savePersistentState() // PERSIST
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
		<-node.leaderChan
		go node.startAppenEntriesHeartBeat()
	}
}
