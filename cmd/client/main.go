package main

import (
	"context"
	"flag"
	"log"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/google-campus/distributed-kv/internal/grpc"
)

func main() {
	addrsStr := flag.String("addr", "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053", "Comma-separated list of cluster addresses")
	op := flag.String("op", "", "Operation: put, get, delete")
	key := flag.String("key", "", "Key for the operation")
	val := flag.String("val", "", "Value (required for put)")
	flag.Parse()

	if *op == "" || *key == "" {
		log.Fatalf("Missing required arguments. Usage: -op <put|get|delete> -key <key> [-val <val>]")
	}

	addrs := strings.Split(*addrsStr, ",")
	if len(addrs) == 0 {
		log.Fatalf("No cluster addresses provided.")
	}

	// Clean address inputs
	for i := range addrs {
		addrs[i] = strings.TrimSpace(addrs[i])
	}

	executeWithRedirects(addrs, *op, *key, *val)
}

func executeWithRedirects(addrs []string, op, key, val string) {
	// Attempt to connect to the cluster. We will try addresses sequentially until we find a responsive node.
	var conn *grpc.ClientConn
	var client pb.KVServiceClient
	var err error

	activeAddrIndex := 0

	for i := 0; i < len(addrs); i++ {
		addr := addrs[i]
		conn, err = grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			client = pb.NewKVServiceClient(conn)
			// Test connection with a short timeout
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			_, err = client.Get(ctx, &pb.GetRequest{Key: "__ping__"})
			cancel()
			// If node responds or redirects (returns leader), we can use it!
			// Note: if node returns leader, it is active, even if key __ping__ is not found.
			if err == nil {
				activeAddrIndex = i
				break
			}
		}
		if conn != nil {
			_ = conn.Close()
		}
	}

	if client == nil {
		log.Fatalf("Failed to connect to any node in the cluster list: %v", addrs)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	for {
		switch strings.ToLower(op) {
		case "put":
			res, err := client.Put(ctx, &pb.PutRequest{Key: key, Value: val})
			if err != nil {
				log.Printf("Error during Put: %v. Retrying next address...", err)
				client, conn = rotateClient(addrs, &activeAddrIndex, conn)
				continue
			}
			if !res.Success {
				if res.LeaderId != "" {
					// Redirect to leader!
					log.Printf("Redirecting write to leader: %s", res.LeaderId)
					client, conn = connectToLeader(addrs, res.LeaderId, conn)
					continue
				}
				log.Fatalf("Put failed: %s", res.Error)
			}
			log.Printf("SUCCESS: PUT key='%s' value='%s'", key, val)
			return

		case "delete":
			res, err := client.Delete(ctx, &pb.DeleteRequest{Key: key})
			if err != nil {
				log.Printf("Error during Delete: %v. Retrying next address...", err)
				client, conn = rotateClient(addrs, &activeAddrIndex, conn)
				continue
			}
			if !res.Success {
				if res.LeaderId != "" {
					log.Printf("Redirecting delete to leader: %s", res.LeaderId)
					client, conn = connectToLeader(addrs, res.LeaderId, conn)
					continue
				}
				log.Fatalf("Delete failed: %s", res.Error)
			}
			log.Printf("SUCCESS: DELETE key='%s'", key)
			return

		case "get":
			res, err := client.Get(ctx, &pb.GetRequest{Key: key})
			if err != nil {
				log.Printf("Error during Get: %v. Retrying next address...", err)
				client, conn = rotateClient(addrs, &activeAddrIndex, conn)
				continue
			}
			if !res.Success {
				if res.LeaderId != "" {
					log.Printf("Redirecting read to leader: %s", res.LeaderId)
					client, conn = connectToLeader(addrs, res.LeaderId, conn)
					continue
				}
				log.Fatalf("Get failed: %s", res.Error)
			}
			log.Printf("SUCCESS: GET key='%s' -> value='%s'", key, res.Value)
			return

		default:
			log.Fatalf("Unknown operation: %s", op)
		}
	}
}

// rotateClient cycles to the next cluster address and establishes a new client.
func rotateClient(addrs []string, activeIndex *int, oldConn *grpc.ClientConn) (pb.KVServiceClient, *grpc.ClientConn) {
	if oldConn != nil {
		_ = oldConn.Close()
	}
	*activeIndex = (*activeIndex + 1) % len(addrs)
	newAddr := addrs[*activeIndex]
	conn, err := grpc.Dial(newAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to reconnect to next node: %v", err)
	}
	return pb.NewKVServiceClient(conn), conn
}

// connectToLeader resolves the leader ID to its corresponding cluster address and connects.
func connectToLeader(addrs []string, leaderID string, oldConn *grpc.ClientConn) (pb.KVServiceClient, *grpc.ClientConn) {
	if oldConn != nil {
		_ = oldConn.Close()
	}
	// For simplicity, we assume leaderID is either the node name or contains its address.
	// Let's resolve leaderID to the address. In our peer list, a node ID matches a peer address.
	// If leaderID contains port (like localhost:50051), we use it directly.
	// If not, we try to match the node suffix/name in the addrs array.
	var leaderAddr string
	for _, addr := range addrs {
		// If the address contains the leader ID or matches, connect.
		// For docker and local tests, we'll map node-1 -> localhost:50051 etc.
		// A simple heuristic: check if address matches the leaderID port or string suffix.
		if strings.Contains(addr, leaderID) {
			leaderAddr = addr
			break
		}
	}
	if leaderAddr == "" {
		// If not found, it might be that the leader ID is already the address, or we just try connecting to it directly!
		leaderAddr = leaderID
	}

	conn, err := grpc.Dial(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to leader address %s: %v", leaderAddr, err)
	}
	return pb.NewKVServiceClient(conn), conn
}
