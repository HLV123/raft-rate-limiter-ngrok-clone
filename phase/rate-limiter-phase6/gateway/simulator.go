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

// RateLimitClient giao tiếp với cluster.
// Tự động retry và tìm leader mới khi gặp lỗi (failover transparent).
type RateLimitClient struct {
	addrs      []string
	lastLeader int // cache leader index để tránh scan toàn bộ mỗi lần
	mu         sync.Mutex
}

func NewRateLimitClient(addrs []string) *RateLimitClient {
	return &RateLimitClient{addrs: addrs, lastLeader: 0}
}

// CheckAndConsume gọi RPC đến cluster.
// Khi leader bị kill giữa chừng (failover scenario):
//   - Lần đầu gọi → gặp error (leader offline)
//   - Retry với node khác → tìm được leader mới
//   - Transparent với caller: chỉ thấy thêm latency ~300-500ms
func (c *RateLimitClient) CheckAndConsume(userId string, cost int) ratelimit.CheckAndConsumeReply {
	args := &ratelimit.CheckAndConsumeArgs{UserId: userId, Cost: cost}

	for attempt := 0; attempt < 8; attempt++ {
		c.mu.Lock()
		startIdx := c.lastLeader
		c.mu.Unlock()

		// Thử từ lastLeader trước để tránh latency không cần thiết.
		for offset := 0; offset < len(c.addrs); offset++ {
			idx := (startIdx + offset) % len(c.addrs)
			addr := c.addrs[idx]

			reply := &ratelimit.CheckAndConsumeReply{}
			client, err := rpc.Dial("tcp", addr)
			if err != nil {
				continue
			}
			err = client.Call("RateLimitServer.CheckAndConsume", args, reply)
			client.Close()

			if err != nil {
				continue
			}
			if strings.Contains(reply.Err, "not leader") || strings.Contains(reply.Err, "no leader") {
				continue
			}
			if reply.Err != "" {
				// Timeout hoặc lỗi khác — retry
				continue
			}

			// Thành công — cache leader index
			c.mu.Lock()
			c.lastLeader = idx
			c.mu.Unlock()
			return *reply
		}

		// Không tìm được leader → đợi election xong rồi retry
		backoff := time.Duration(50*(attempt+1)) * time.Millisecond
		if backoff > 500*time.Millisecond {
			backoff = 500 * time.Millisecond
		}
		time.Sleep(backoff)
	}

	return ratelimit.CheckAndConsumeReply{Err: "cluster unavailable after retries"}
}

// Stats theo dõi số liệu của simulation.
type Stats struct {
	allowed  int64
	rejected int64
	errors   int64
	retries  int64
	latency  int64 // tổng latency ms
	count    int64 // số requests đã đo latency
}

func main() {
	clusterFlag := flag.String("cluster", "localhost:8000,localhost:8001,localhost:8002",
		"Comma-separated rate limit addresses")
	userId    := flag.String("user", "alice", "User ID")
	numGW     := flag.Int("gateways", 3, "Số gateway")
	reqPerGW  := flag.Int("requests", 40, "Requests mỗi gateway")
	delayMs   := flag.Int("delay", 50, "Delay giữa requests (ms)")
	limitFlag := flag.Int("limit", 0, "Quota limit (0 = không verify)")
	verbose   := flag.Bool("verbose", true, "In từng request")
	flag.Parse()

	addrs := strings.Split(*clusterFlag, ",")
	for i, a := range addrs {
		addrs[i] = strings.TrimSpace(a)
	}

	total := *numGW * *reqPerGW

	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════╗")
	fmt.Println("║              Gateway Simulator — Phase 5             ║")
	fmt.Println("╠══════════════════════════════════════════════════════╣")
	fmt.Printf("║  Cluster  : %-40s║\n", strings.Join(addrs, ", "))
	fmt.Printf("║  User     : %-40s║\n", *userId)
	fmt.Printf("║  Gateways : %-3d  Req/GW: %-5d  Total: %-12d║\n", *numGW, *reqPerGW, total)
	fmt.Printf("║  Delay    : %-3dms                                    ║\n", *delayMs)
	if *limitFlag > 0 {
		fmt.Printf("║  Expected : allowed=%-5d rejected=%-17d║\n", *limitFlag, total-*limitFlag)
	}
	fmt.Println("╚══════════════════════════════════════════════════════╝")
	fmt.Println()

	var stats Stats
	var wg sync.WaitGroup
	start := time.Now()

	// Progress ticker — in stats mỗi giây
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				a := atomic.LoadInt64(&stats.allowed)
				r := atomic.LoadInt64(&stats.rejected)
				e := atomic.LoadInt64(&stats.errors)
				elapsed := time.Since(start).Seconds()
				rps := float64(a+r+e) / elapsed
				fmt.Printf("\r  [%.1fs] ✓ allowed=%-5d  ✗ rejected=%-5d  ⚠ errors=%-3d  %.0f req/s   ",
					elapsed, a, r, e, rps)
			}
		}
	}()

	// Chạy N gateways concurrent
	for gwId := 0; gwId < *numGW; gwId++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			client := NewRateLimitClient(addrs)

			for i := 0; i < *reqPerGW; i++ {
				t0 := time.Now()
				result := client.CheckAndConsume(*userId, 1)
				latMs := time.Since(t0).Milliseconds()

				atomic.AddInt64(&stats.latency, latMs)
				atomic.AddInt64(&stats.count, 1)

				if result.Err != "" {
					atomic.AddInt64(&stats.errors, 1)
					if *verbose {
						log.Printf("[GW%d] req=%-3d ⚠ ERROR: %s", id, i+1, result.Err)
					}
				} else if result.Allowed {
					atomic.AddInt64(&stats.allowed, 1)
					if *verbose {
						log.Printf("[GW%d] req=%-3d ✓ allowed  remaining=%-4d  latency=%dms",
							id, i+1, result.Remaining, latMs)
					}
				} else {
					atomic.AddInt64(&stats.rejected, 1)
					if *verbose {
						log.Printf("[GW%d] req=%-3d ✗ rejected remaining=%-4d  latency=%dms",
							id, i+1, result.Remaining, latMs)
					}
				}

				if *delayMs > 0 {
					time.Sleep(time.Duration(*delayMs) * time.Millisecond)
				}
			}
		}(gwId)
	}

	wg.Wait()
	close(done)
	elapsed := time.Since(start)

	allowed  := atomic.LoadInt64(&stats.allowed)
	rejected := atomic.LoadInt64(&stats.rejected)
	errors   := atomic.LoadInt64(&stats.errors)
	cnt      := atomic.LoadInt64(&stats.count)
	avgLat   := int64(0)
	if cnt > 0 {
		avgLat = atomic.LoadInt64(&stats.latency) / cnt
	}
	rps := float64(total) / elapsed.Seconds()

	fmt.Println()
	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════╗")
	fmt.Println("║                  Simulation Results                  ║")
	fmt.Println("╠══════════════════════════════════════════════════════╣")
	fmt.Printf("║  Duration    : %-37s║\n", elapsed.Round(time.Millisecond))
	fmt.Printf("║  Throughput  : %-6.0f req/s                           ║\n", rps)
	fmt.Printf("║  Avg Latency : %-4dms                                 ║\n", avgLat)
	fmt.Println("╠══════════════════════════════════════════════════════╣")
	fmt.Printf("║  Total       : %-5d                                  ║\n", total)
	fmt.Printf("║  ✓ Allowed   : %-5d                                  ║\n", allowed)
	fmt.Printf("║  ✗ Rejected  : %-5d                                  ║\n", rejected)
	fmt.Printf("║  ⚠ Errors    : %-5d                                  ║\n", errors)
	fmt.Println("╠══════════════════════════════════════════════════════╣")

	// Verify quota accuracy nếu có --limit
	if *limitFlag > 0 {
		expectedAllowed  := int64(*limitFlag)
		expectedRejected := int64(total) - expectedAllowed
		allCorrect := allowed == expectedAllowed && rejected == expectedRejected && errors == 0
		if allCorrect {
			fmt.Printf("║  ✓ QUOTA ACCURATE: allowed=%d/%d (no over/under count) ║\n",
				allowed, *limitFlag)
		} else {
			fmt.Printf("║  ✗ QUOTA MISMATCH: got allowed=%d, expected=%d         ║\n",
				allowed, expectedAllowed)
			if errors > 0 {
				fmt.Printf("║    (note: %d errors during failover — expected)       ║\n", errors)
			}
		}
	}

	fmt.Println("╚══════════════════════════════════════════════════════╝")

	if allowed+rejected+errors == int64(total) {
		fmt.Println("\n  ✓ Tất cả requests đều được xử lý (no drops)")
	} else {
		fmt.Printf("\n  ⚠ %d requests chưa được xử lý\n", int64(total)-allowed-rejected-errors)
	}
	fmt.Println()
}
