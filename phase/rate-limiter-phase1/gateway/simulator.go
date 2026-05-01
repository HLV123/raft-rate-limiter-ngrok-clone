package main

import (
	"flag"
	"fmt"
	"log"
	"net/rpc"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"rate-limiter/ratelimit"
)

// RateLimitClient là client giao tiếp với rate limiter cluster.
// Tự động retry và find leader nếu gặp "not leader" error.
type RateLimitClient struct {
	addrs []string
}

func NewRateLimitClient(addrs []string) *RateLimitClient {
	return &RateLimitClient{addrs: addrs}
}

// CheckAndConsume gọi RPC đến cluster, tự retry nếu gặp non-leader node.
func (c *RateLimitClient) CheckAndConsume(userId string, cost int) ratelimit.CheckAndConsumeReply {
	args := &ratelimit.CheckAndConsumeArgs{UserId: userId, Cost: cost}
	reply := &ratelimit.CheckAndConsumeReply{}

	for attempt := 0; attempt < 5; attempt++ {
		for _, addr := range c.addrs {
			client, err := rpc.Dial("tcp", addr)
			if err != nil {
				continue
			}

			err = client.Call("RateLimitServer.CheckAndConsume", args, reply)
			client.Close()

			if err != nil {
				continue
			}
			if reply.Err == "not leader" || strings.Contains(reply.Err, "not leader") {
				continue
			}
			return *reply
		}
		time.Sleep(200 * time.Millisecond)
	}

	reply.Err = "all nodes unreachable or no leader"
	return *reply
}

func main() {
	addrsFlag := flag.String("cluster", "localhost:8000,localhost:8001,localhost:8002",
		"Comma-separated rate limit addresses")
	userId := flag.String("user", "alice", "User ID để simulate")
	numGateways := flag.Int("gateways", 3, "Số gateway giả lập")
	reqPerGW := flag.Int("requests", 40, "Số request mỗi gateway gửi")
	delayMs := flag.Int("delay", 50, "Delay giữa requests (ms)")
	flag.Parse()

	addrs := strings.Split(*addrsFlag, ",")
	for i, a := range addrs {
		addrs[i] = strings.TrimSpace(a)
	}

	log.Printf("=== Gateway Simulator ===")
	log.Printf("Cluster  : %v", addrs)
	log.Printf("User     : %s", *userId)
	log.Printf("Gateways : %d", *numGateways)
	log.Printf("Req/GW   : %d (tổng %d)", *reqPerGW, *numGateways * *reqPerGW)
	log.Printf("Delay    : %dms", *delayMs)
	log.Printf("========================")

	var (
		totalAllowed  int64
		totalRejected int64
		totalErrors   int64
		wg            sync.WaitGroup
	)

	start := time.Now()

	for gwId := 0; gwId < *numGateways; gwId++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			client := NewRateLimitClient(addrs)

			for i := 0; i < *reqPerGW; i++ {
				result := client.CheckAndConsume(*userId, 1)

				if result.Err != "" {
					atomic.AddInt64(&totalErrors, 1)
					log.Printf("[GW%d] req=%d ERROR: %s", id, i+1, result.Err)
				} else if result.Allowed {
					atomic.AddInt64(&totalAllowed, 1)
					log.Printf("[GW%d] req=%d ✓ allowed remaining=%d",
						id, i+1, result.Remaining)
				} else {
					atomic.AddInt64(&totalRejected, 1)
					log.Printf("[GW%d] req=%d ✗ rejected remaining=%d",
						id, i+1, result.Remaining)
				}

				if *delayMs > 0 {
					time.Sleep(time.Duration(*delayMs) * time.Millisecond)
				}
			}
		}(gwId)
	}

	wg.Wait()
	elapsed := time.Since(start)

	fmt.Printf("\n=== Kết quả Simulation ===\n")
	fmt.Printf("Thời gian     : %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Tổng requests : %d\n", *numGateways * *reqPerGW)
	fmt.Printf("✓ Allowed     : %d\n", atomic.LoadInt64(&totalAllowed))
	fmt.Printf("✗ Rejected    : %d\n", atomic.LoadInt64(&totalRejected))
	fmt.Printf("⚠ Errors      : %d\n", atomic.LoadInt64(&totalErrors))
	fmt.Printf("==========================\n")

	allowed := atomic.LoadInt64(&totalAllowed)
	rejected := atomic.LoadInt64(&totalRejected)
	errors := atomic.LoadInt64(&totalErrors)
	total := int64(*numGateways * *reqPerGW)

	if allowed+rejected+errors == total {
		fmt.Printf("✓ Tất cả %d requests đều được xử lý\n", total)
	}
}
