package main

import (
	"flag"
	"fmt"
	"log"
	"net/rpc"
	"os"
	"strings"
	"time"

	"rate-limiter/ratelimit"
)

// callNode gọi RPC đến một node cụ thể.
func callNode(addr, method string, args, reply interface{}) error {
	client, err := rpc.Dial("tcp", addr)
	if err != nil {
		return err
	}
	defer client.Close()
	return client.Call(method, args, reply)
}

// findLeader thử từng node và trả về addr của leader.
func findLeader(addrs []string) (string, ratelimit.GetClusterStatusReply) {
	for _, addr := range addrs {
		args := &ratelimit.GetClusterStatusArgs{}
		reply := &ratelimit.GetClusterStatusReply{}
		if err := callNode(addr, "RateLimitServer.GetClusterStatus", args, reply); err != nil {
			continue
		}
		if reply.IsLeader {
			return addr, *reply
		}
	}
	return "", ratelimit.GetClusterStatusReply{}
}

// cmdSetPolicy gửi lệnh set policy đến cluster.
func cmdSetPolicy(addrs []string, userId string, limit int, window int) {
	args := &ratelimit.SetPolicyArgs{
		UserId:        userId,
		Limit:         limit,
		WindowSeconds: window,
	}
	reply := &ratelimit.SetPolicyReply{}

	for _, addr := range addrs {
		err := callNode(addr, "RateLimitServer.SetPolicy", args, reply)
		if err != nil {
			continue
		}
		if reply.Err != "" && reply.Err != "not leader" {
			fmt.Fprintf(os.Stderr, "Lỗi: %s\n", reply.Err)
			return
		}
		if reply.Err == "" {
			fmt.Printf("✓ Đã set policy: user=%s limit=%d window=%ds\n",
				userId, limit, window)
			return
		}
	}
	fmt.Fprintf(os.Stderr, "✗ Không set được policy (không tìm thấy leader)\n")
}

// cmdConsume gửi một CheckAndConsume request.
func cmdConsume(addrs []string, userId string, cost int) {
	args := &ratelimit.CheckAndConsumeArgs{UserId: userId, Cost: cost}
	reply := &ratelimit.CheckAndConsumeReply{}

	for attempt := 0; attempt < 3; attempt++ {
		for _, addr := range addrs {
			err := callNode(addr, "RateLimitServer.CheckAndConsume", args, reply)
			if err != nil {
				continue
			}
			if strings.Contains(reply.Err, "not leader") {
				continue
			}
			if reply.Err != "" {
				fmt.Fprintf(os.Stderr, "✗ Lỗi: %s\n", reply.Err)
				return
			}
			if reply.Allowed {
				fmt.Printf("✓ allowed=true  remaining=%d\n", reply.Remaining)
			} else {
				fmt.Printf("✗ allowed=false remaining=%d (quota exhausted)\n", reply.Remaining)
			}
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	fmt.Fprintln(os.Stderr, "✗ Không kết nối được đến cluster")
}

// cmdGetQuota xem quota của một user.
func cmdGetQuota(addrs []string, userId string) {
	args := &ratelimit.GetQuotaArgs{UserId: userId}
	reply := &ratelimit.GetQuotaReply{}

	for _, addr := range addrs {
		err := callNode(addr, "RateLimitServer.GetQuota", args, reply)
		if err != nil {
			continue
		}
		resetSec := reply.ResetInMs / 1000
		fmt.Printf("User: %-15s Remaining: %4d / %4d  Reset in: %ds\n",
			userId, reply.Remaining, reply.Limit, resetSec)
		return
	}
	fmt.Fprintln(os.Stderr, "✗ Không kết nối được đến cluster")
}

// cmdWatch hiển thị dashboard real-time.
func cmdWatch(addrs []string, refreshMs int) {
	fmt.Println("Dashboard đang chạy... (Ctrl+C để dừng)")

	for {
		// Clear screen (Windows compatible).
		fmt.Print("\033[2J\033[H")

		fmt.Println("┌─────────────────────────────────────────────────────┐")
		fmt.Println("│          Distributed Rate Limiter — Dashboard        │")
		fmt.Printf("│  %-51s│\n", time.Now().Format("15:04:05.000"))
		fmt.Println("├────────────────┬──────────────┬───────────┬──────────┤")
		fmt.Println("│  User          │  Policy      │ Remaining │ Reset    │")
		fmt.Println("├────────────────┼──────────────┼───────────┼──────────┤")

		// Lấy quota của các users phổ biến.
		users := []string{"alice", "bob", "charlie"}
		for _, user := range users {
			args := &ratelimit.GetQuotaArgs{UserId: user}
			reply := &ratelimit.GetQuotaReply{}
			found := false

			for _, addr := range addrs {
				err := callNode(addr, "RateLimitServer.GetQuota", args, reply)
				if err == nil {
					found = true
					break
				}
			}

			if found {
				resetSec := float64(reply.ResetInMs) / 1000.0
				policy := fmt.Sprintf("%d/%ds", reply.Limit, 0)
				// Lấy window từ policy (simplified).
				fmt.Printf("│  %-14s│  %-12s│  %5d    │  %5.1fs  │\n",
					user, policy, reply.Remaining, resetSec)
			} else {
				fmt.Printf("│  %-14s│  %-12s│  %5s    │  %5s   │\n",
					user, "N/A", "-", "-")
			}
		}

		fmt.Println("├────────────────────────────────────────────────────┤")

		// Cluster status.
		fmt.Print("│  Cluster: ")
		nodeNames := []string{"Node0", "Node1", "Node2"}
		leaderFound := false
		for i, addr := range addrs {
			args := &ratelimit.GetClusterStatusArgs{}
			reply := &ratelimit.GetClusterStatusReply{}
			err := callNode(addr, "RateLimitServer.GetClusterStatus", args, reply)
			if err != nil {
				fmt.Printf("%s(✗) ", nodeNames[i])
			} else if reply.IsLeader {
				fmt.Printf("%s(L) ", nodeNames[i])
				leaderFound = true
			} else {
				fmt.Printf("%s(F) ", nodeNames[i])
			}
		}
		_ = leaderFound

		// Lấy term từ bất kỳ node nào.
		termReply := &ratelimit.GetClusterStatusReply{}
		for _, addr := range addrs {
			args := &ratelimit.GetClusterStatusArgs{}
			if err := callNode(addr, "RateLimitServer.GetClusterStatus", args, termReply); err == nil {
				break
			}
		}
		fmt.Printf("  Term: %d", termReply.Term)
		fmt.Println()
		fmt.Println("└─────────────────────────────────────────────────────┘")
		fmt.Printf("\nRefresh mỗi %dms. Ctrl+C để thoát.\n", refreshMs)

		time.Sleep(time.Duration(refreshMs) * time.Millisecond)
	}
}

func main() {
	clusterFlag := flag.String("cluster", "localhost:8000,localhost:8001,localhost:8002",
		"Comma-separated rate limit addresses")

	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, `CLI Dashboard cho Distributed Rate Limiter

Usage:
  go run cli/dashboard.go [flags] <command> [command-flags]

Commands:
  watch                  Hiển thị dashboard real-time
  get-quota              Xem quota của user
  set-policy             Cài đặt quota policy
  consume                Gửi một request consume quota
  status                 Xem cluster status

Examples:
  go run cli/dashboard.go watch
  go run cli/dashboard.go get-quota --user alice
  go run cli/dashboard.go set-policy --user alice --limit 100 --window 60
  go run cli/dashboard.go consume --user alice --cost 1
  go run cli/dashboard.go status`)
	}

	flag.Parse()

	if flag.NArg() < 1 {
		flag.Usage()
		os.Exit(1)
	}

	addrs := strings.Split(*clusterFlag, ",")
	for i, a := range addrs {
		addrs[i] = strings.TrimSpace(a)
	}

	cmd := flag.Arg(0)

	// Sub-command flags.
	subFlags := flag.NewFlagSet(cmd, flag.ExitOnError)

	switch cmd {
	case "watch":
		refresh := subFlags.Int("refresh", 1000, "Refresh interval (ms)")
		subFlags.Parse(flag.Args()[1:])
		cmdWatch(addrs, *refresh)

	case "get-quota":
		user := subFlags.String("user", "alice", "User ID")
		subFlags.Parse(flag.Args()[1:])
		cmdGetQuota(addrs, *user)

	case "set-policy":
		user := subFlags.String("user", "", "User ID")
		limit := subFlags.Int("limit", 100, "Max requests per window")
		window := subFlags.Int("window", 60, "Window size (seconds)")
		subFlags.Parse(flag.Args()[1:])
		if *user == "" {
			fmt.Fprintln(os.Stderr, "Lỗi: --user là bắt buộc")
			os.Exit(1)
		}
		cmdSetPolicy(addrs, *user, *limit, *window)

	case "consume":
		user := subFlags.String("user", "", "User ID")
		cost := subFlags.Int("cost", 1, "Cost per request")
		subFlags.Parse(flag.Args()[1:])
		if *user == "" {
			fmt.Fprintln(os.Stderr, "Lỗi: --user là bắt buộc")
			os.Exit(1)
		}
		cmdConsume(addrs, *user, *cost)

	case "status":
		fmt.Println("=== Cluster Status ===")
		nodeNames := []string{"Node0(:8000)", "Node1(:8001)", "Node2(:8002)"}
		for i, addr := range addrs {
			args := &ratelimit.GetClusterStatusArgs{}
			reply := &ratelimit.GetClusterStatusReply{}
			err := callNode(addr, "RateLimitServer.GetClusterStatus", args, reply)
			if err != nil {
				fmt.Printf("%-20s ✗ offline (%v)\n", nodeNames[i], err)
				continue
			}
			role := "Follower"
			if reply.IsLeader {
				role = "LEADER ★"
			}
			fmt.Printf("%-20s term=%-3d  %s\n", nodeNames[i], reply.Term, role)
		}

	default:
		log.Printf("Unknown command: %s", cmd)
		flag.Usage()
		os.Exit(1)
	}
}
