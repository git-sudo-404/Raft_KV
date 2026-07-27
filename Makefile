.PHONY: proto_gen
proto_gen:
	protoc --go_out=. --go_opt=paths=source_relative \
	--go-grpc_out=. --go-grpc_opt=paths=source_relative \
	proto/raft.proto

# --- New Node Command ---

# 1. Extract the second argument (the port) if the first command is "new_node"
ifeq (new_node,$(firstword $(MAKECMDGOALS)))
  PORT_ARG := $(word 2, $(MAKECMDGOALS))
  # 2. Create a dummy rule for the port number so Make doesn't throw an error
  $(eval $(PORT_ARG):;@:)
endif

.PHONY: new_node
new_node:
	@if [ -z "$(PORT_ARG)" ]; then \
		echo "Error: Please provide a port number. Usage: make new_node <port>"; \
		exit 1; \
	fi
	@echo "Starting node$(PORT_ARG) on port $(PORT_ARG)..."
	go run main.go -id=node$(PORT_ARG) -port=$(PORT_ARG) -peers="$(PEERS)"

.PHONY: test_cluster
test_cluster:
	go test -v -run TestRaftClusterWithChaosAndFileCommands cluster_test.go
