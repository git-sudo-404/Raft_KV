package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"strings"

	"github.com/git-sudo-404/Raft_KV/internal/raft"
	"github.com/git-sudo-404/Raft_KV/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	// 1. Parse command-line arguments
	nodeID := flag.String("id", "", "Unique ID of this Raft node")
	port := flag.String("port", "", "Port for this node to listen on (e.g. 50051)")
	peersFlag := flag.String("peers", "", "Comma-separated peer list id=host:port (e.g. node2=localhost:50052,node3=localhost:50053)")
	flag.Parse()

	if *nodeID == "" || *port == "" {
		log.Fatalf("Usage: go run main.go -id=<node_id> -port=<port> -peers=<peer_list>")
	}

	// 2. Parse peer list and create gRPC connections to each peer
	peerClients := make(map[string]*raft.PeerClient)

	if *peersFlag != "" {
		peerSpecs := strings.Split(*peersFlag, ",")
		for _, spec := range peerSpecs {
			parts := strings.Split(spec, "=")
			if len(parts) != 2 {
				continue
			}
			pID, pAddr := parts[0], parts[1]

			// Establish insecure gRPC connection to peer
			conn, err := grpc.Dial(pAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				log.Fatalf("Failed to connect to peer %s at %s: %v", pID, pAddr, err)
			}

			peerClients[pID] = &raft.PeerClient{
				ID:     pID,
				Addr:   pAddr,
				Client: proto.NewRaftClient(conn),
			}
		}
	}

	// 3. Instantiate RaftNode
	node := raft.NewRaftNode(*nodeID, peerClients)

	// 4. Start background Raft event loops
	go node.RunElectionTimer()
	go node.PollNodeRoleChangeToLeader()
	go node.StartApplying()

	// 5. Start gRPC Server
	listener, err := net.Listen("tcp", fmt.Sprintf(":%s", *port))
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", *port, err)
	}

	grpcServer := grpc.NewServer()
	proto.RegisterRaftServer(grpcServer, node)

	log.Printf("[Node %s] Server running on port %s...", *nodeID, *port)
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("gRPC server crashed: %v", err)
	}
}
