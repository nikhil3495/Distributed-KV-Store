package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"google.golang.org/grpc"

	pb "github.com/google-campus/distributed-kv/internal/grpc"
	"github.com/google-campus/distributed-kv/internal/metrics"
	"github.com/google-campus/distributed-kv/internal/raft"
	"github.com/google-campus/distributed-kv/internal/storage"
)

func main() {
	nodeID := flag.String("id", "", "Unique ID of this Raft node")
	bindAddr := flag.String("addr", "", "gRPC bind address (e.g. 127.0.0.1:50051)")
	peersStr := flag.String("peers", "", "Comma-separated peer mappings (e.g. node-1=127.0.0.1:50051,node-2=127.0.0.1:50052)")
	metricsPort := flag.Int("metrics-port", 2112, "Prometheus metrics HTTP port")
	flag.Parse()

	if *nodeID == "" || *bindAddr == "" || *peersStr == "" {
		log.Fatalf("Missing required flags. Usage: -id <id> -addr <address> -peers <peers>")
	}

	// Parse peers list
	peers := make(map[string]string)
	mappings := strings.Split(*peersStr, ",")
	for _, mapping := range mappings {
		parts := strings.Split(mapping, "=")
		if len(parts) != 2 {
			log.Fatalf("Invalid peer mapping format: %s", mapping)
		}
		peers[parts[0]] = parts[1]
	}

	log.Printf("[%s] Initializing storage and WAL...", *nodeID)
	kvEngine := storage.NewMemEngine()

	// Data directory for WAL/snapshots
	dataDir := fmt.Sprintf("data/%s", *nodeID)
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Fatalf("Failed to create data directory: %v", err)
	}
	walPath := fmt.Sprintf("%s/%s.wal", dataDir, *nodeID)

	// Create Raft Node
	node, err := raft.NewRaftNode(*nodeID, peers, kvEngine, walPath)
	if err != nil {
		log.Fatalf("Failed to create Raft node: %v", err)
	}

	// Start Prometheus Metrics server
	log.Printf("[%s] Starting metrics server on port %d...", *nodeID, *metricsPort)
	metrics.StartMetricsServer(*metricsPort)

	// Start TCP listener
	lis, err := net.Listen("tcp", *bindAddr)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", *bindAddr, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRaftConsensusServer(grpcServer, node)
	pb.RegisterKVServiceServer(grpcServer, node)

	// Start Raft node background logic
	log.Printf("[%s] Starting Raft Node consensus loop...", *nodeID)
	node.Start()

	// Start gRPC server
	go func() {
		log.Printf("[%s] Listening on %s...", *nodeID, *bindAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("[%s] gRPC server exited: %v", *nodeID, err)
		}
	}()

	// Graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	log.Printf("[%s] Shutting down node...", *nodeID)
	grpcServer.GracefulStop()
	node.Stop()
	log.Printf("[%s] Node successfully stopped.", *nodeID)
}
