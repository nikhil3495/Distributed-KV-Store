package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/google-campus/distributed-kv/internal/grpc"
)

type result struct {
	duration time.Duration
	success  bool
}

func main() {
	addrsStr := flag.String("addr", "127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053", "Comma-separated cluster addresses")
	concurrency := flag.Int("concurrency", 50, "Number of concurrent workers")
	totalOps := flag.Int("ops", 5000, "Total number of operations to run")
	readRatio := flag.Float64("read-ratio", 0.5, "Ratio of GET operations (0.0 to 1.0)")
	flag.Parse()

	addrs := strings.Split(*addrsStr, ",")
	for i := range addrs {
		addrs[i] = strings.TrimSpace(addrs[i])
	}

	log.Printf("Starting benchmark: concurrency=%d, totalOps=%d, readRatio=%.2f", *concurrency, *totalOps, *readRatio)

	// Establish connections to all nodes
	var clients []pb.KVServiceClient
	var conns []*grpc.ClientConn
	for _, addr := range addrs {
		conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			clients = append(clients, pb.NewKVServiceClient(conn))
			conns = append(conns, conn)
		}
	}

	if len(clients) == 0 {
		log.Fatalf("Failed to connect to any cluster address")
	}
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()

	results := make([]result, *totalOps)
	var wg sync.WaitGroup
	opsPerWorker := *totalOps / *concurrency

	startTime := time.Now()

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))

			for i := 0; i < opsPerWorker; i++ {
				opIndex := workerID*opsPerWorker + i
				if opIndex >= *totalOps {
					break
				}

				key := fmt.Sprintf("key-%d", r.Intn(1000))
				isRead := r.Float64() < *readRatio

				// Select a random client node to start with
				cliIndex := r.Intn(len(clients))
				client := clients[cliIndex]

				opStart := time.Now()
				success := false

				// Implement simple retry with redirection support
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				for attempt := 0; attempt < 3; attempt++ {
					if isRead {
						res, err := client.Get(ctx, &pb.GetRequest{Key: key})
						if err == nil {
							if !res.Success && res.LeaderId != "" {
								// Redirect to leader
								client = getClientForLeader(addrs, clients, res.LeaderId)
								continue
							}
							success = res.Success || res.Error == "key not found"
							break
						}
					} else {
						val := fmt.Sprintf("val-%d", r.Intn(10000))
						res, err := client.Put(ctx, &pb.PutRequest{Key: key, Value: val})
						if err == nil {
							if !res.Success && res.LeaderId != "" {
								// Redirect to leader
								client = getClientForLeader(addrs, clients, res.LeaderId)
								continue
							}
							success = res.Success
							break
						}
					}
					// Rotate client if error
					cliIndex = (cliIndex + 1) % len(clients)
					client = clients[cliIndex]
				}
				cancel()

				results[opIndex] = result{
					duration: time.Since(opStart),
					success:  success,
				}
			}
		}(w)
	}

	wg.Wait()
	totalDuration := time.Since(startTime)

	// Analyze results
	var durations []time.Duration
	successCount := 0
	for _, res := range results {
		if res.success {
			successCount++
		}
		if res.duration > 0 {
			durations = append(durations, res.duration)
		}
	}

	sort.Slice(durations, func(i, j int) bool {
		return durations[i] < durations[j]
	})

	qps := float64(len(results)) / totalDuration.Seconds()
	p50 := time.Duration(0)
	p90 := time.Duration(0)
	p99 := time.Duration(0)

	if len(durations) > 0 {
		p50 = durations[len(durations)*50/100]
		p90 = durations[len(durations)*90/100]
		p99 = durations[len(durations)*99/100]
	}

	fmt.Println("\n================ BENCHMARK RESULTS ================")
	fmt.Printf("Total Time Elapsed : %v\n", totalDuration)
	fmt.Printf("Concurrency Level  : %d workers\n", *concurrency)
	fmt.Printf("Completed Ops      : %d\n", len(results))
	fmt.Printf("Successful Ops     : %d (%.2f%%)\n", successCount, float64(successCount)/float64(len(results))*100)
	fmt.Printf("Throughput (QPS)   : %.2f ops/sec\n", qps)
	fmt.Println("----------------- Latency Stats -----------------")
	fmt.Printf("p50 (Median)       : %v\n", p50)
	fmt.Printf("p90                : %v\n", p90)
	fmt.Printf("p99                : %v\n", p99)
	fmt.Println("===================================================")
}

func getClientForLeader(addrs []string, clients []pb.KVServiceClient, leaderID string) pb.KVServiceClient {
	for i, addr := range addrs {
		if strings.Contains(addr, leaderID) {
			return clients[i]
		}
	}
	return clients[0] // fallback
}
