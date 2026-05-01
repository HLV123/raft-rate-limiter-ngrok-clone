package main

import (
	"flag"
	"fmt"
	"net/rpc"
	"os"
	"strings"
	"time"

	"rate-limiter/ratelimit"
)

func callNode(addr, method string, args, reply interface{}) error {
	client, err := rpc.Dial("tcp", addr)
	if err != nil {
		return err
	}
	defer client.Close()
	return client.Call(method, args, reply)
}

func getNodeStatus(addr string) *ratelimit.GetClusterStatusReply {
	args := &ratelimit.GetClusterStatusArgs{}
	reply := &ratelimit.GetClusterStatusReply{}
	if err := callNode(addr, "RateLimitServer.GetClusterStatus", args, reply); err != nil {
		return nil
	}
	return reply
}

func cmdStatus(addrs []string) {
	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════════════════════════╗")
	fmt.Println("║              Distributed Rate Limiter — Cluster Status                  ║")
	fmt.Printf("║  %-72s║\n", "  "+time.Now().Format("2006-01-02 15:04:05.000"))
	fmt.Println("╠══════╦═════════════╦═══════════╦══════════╦═══════════╦══════════════════╣")
	fmt.Println("║ Node ║   State     ║   Term    ║  LogLen  ║ Applied   ║  Leader Addr     ║")
	fmt.Println("╠══════╬═════════════╬═══════════╬══════════╬═══════════╬══════════════════╣")

	leaderCount := 0
	offlineCount := 0

	for i, addr := range addrs {
		s := getNodeStatus(addr)
		if s == nil {
			fmt.Printf("║  %d   ║  %-9s  ║  %-7s  ║  %-6s  ║  %-7s  ║  %-16s║\n",
				i, "OFFLINE", "-", "-", "-", "-")
			offlineCount++
			continue
		}
		stateStr := s.State
		if s.IsLeader {
			stateStr = "LEADER ★"
			leaderCount++
		}
		leaderShort := s.LeaderAddr
		if len(leaderShort) > 16 {
			leaderShort = leaderShort[len(leaderShort)-16:]
		}
		fmt.Printf("║  %d   ║  %-9s  ║  %-7d  ║  %-6d  ║  %-7d  ║  %-16s║\n",
			i, stateStr, s.Term, s.LogLen, s.LastApplied, leaderShort)
	}

	fmt.Println("╚══════╩═════════════╩═══════════╩══════════╩═══════════╩══════════════════╝")

	online := len(addrs) - offlineCount
	fmt.Printf("\n  Online: %d/%d  |  ", online, len(addrs))
	if leaderCount == 1 {
		fmt.Printf("Leader: ✓  |  Quorum: ")
		if online >= 2 {
			fmt.Printf("✓ (can tolerate %d more failure)\n", online-1)
		} else {
			fmt.Printf("✗ (need ≥ 2/3 nodes)\n")
		}
	} else if leaderCount == 0 {
		fmt.Printf("Leader: ✗ (electing...)  |  Quorum: ")
		if online >= 2 {
			fmt.Println("✓")
		} else {
			fmt.Println("✗")
		}
	} else {
		fmt.Printf("⚠ SPLIT BRAIN: %d leaders!\n", leaderCount)
	}
	fmt.Println()
}

func cmdWatchElection(addrs []string, refreshMs int) {
	fmt.Println("Monitoring elections... Ctrl+C để dừng")
	fmt.Println("→ Đóng terminal của leader để test failover")
	fmt.Println()

	prevTerms := make([]int, len(addrs))
	prevLeader := -1
	electionCount := 0
	type Event struct {
		t   time.Time
		msg string
	}
	events := make([]Event, 0, 10)

	addEvent := func(msg string) {
		events = append(events, Event{time.Now(), msg})
		if len(events) > 8 {
			events = events[len(events)-8:]
		}
	}

	for {
		fmt.Print("\033[2J\033[H")

		statuses := make([]*ratelimit.GetClusterStatusReply, len(addrs))
		currentLeader := -1
		maxTerm := 0

		for i, addr := range addrs {
			statuses[i] = getNodeStatus(addr)
			if statuses[i] != nil {
				if statuses[i].Term > maxTerm {
					maxTerm = statuses[i].Term
				}
				if statuses[i].IsLeader {
					currentLeader = i
				}
			}
		}

		electionDetected := false
		for i, s := range statuses {
			if s != nil && s.Term > prevTerms[i] {
				electionDetected = true
				addEvent(fmt.Sprintf("🗳  Election! term %d → %d", prevTerms[i], s.Term))
			}
			if s != nil {
				prevTerms[i] = s.Term
			}
		}
		if electionDetected {
			electionCount++
		}

		if currentLeader != prevLeader {
			if prevLeader == -1 && currentLeader != -1 {
				addEvent(fmt.Sprintf("★  Leader elected: Node %d (term=%d)", currentLeader, maxTerm))
			} else if prevLeader != -1 && currentLeader == -1 {
				addEvent(fmt.Sprintf("⚡ Leader Node %d OFFLINE — electing...", prevLeader))
			} else if currentLeader != -1 {
				addEvent(fmt.Sprintf("⚡ FAILOVER: Node %d → Node %d (term=%d)", prevLeader, currentLeader, maxTerm))
			}
			prevLeader = currentLeader
		}

		now := time.Now().Format("15:04:05.000")
		fmt.Printf("╔══════════════════════════════════════════════════════╗\n")
		fmt.Printf("║  Election Monitor  %s   Elections: %-4d       ║\n", now, electionCount)
		fmt.Printf("╠══════╦═════════════╦═════════╦═══════════════════════╣\n")
		fmt.Printf("║ Node ║ State       ║  Term   ║ Info                  ║\n")
		fmt.Printf("╠══════╬═════════════╬═════════╬═══════════════════════╣\n")

		for i, s := range statuses {
			if s == nil {
				fmt.Printf("║  %d   ║ %-11s ║  %-5s  ║ %-21s║\n", i, "OFFLINE", "-", "✗ unreachable")
				continue
			}
			stateStr := s.State
			info := "● following"
			if s.IsLeader {
				stateStr = "LEADER ★"
				info = "♦ serving requests"
			} else if s.State == "Candidate" {
				stateStr = "CANDIDATE"
				info = "⟳ requesting votes"
			}
			termStr := fmt.Sprintf("%d", s.Term)
			if electionDetected && s.Term == maxTerm {
				termStr = fmt.Sprintf("%d↑", s.Term)
			}
			fmt.Printf("║  %d   ║ %-11s ║  %-5s  ║ %-21s║\n", i, stateStr, termStr, info)
		}

		fmt.Printf("╠══════════════════════════════════════════════════════╣\n")
		fmt.Printf("║ Recent Events                                        ║\n")
		fmt.Printf("╠══════════════════════════════════════════════════════╣\n")

		if len(events) == 0 {
			fmt.Printf("║  (no events yet)                                     ║\n")
		}
		for _, e := range events {
			msg := fmt.Sprintf("%s %s", e.t.Format("15:04:05"), e.msg)
			if len(msg) > 52 {
				msg = msg[:52]
			}
			fmt.Printf("║  %-52s║\n", msg)
		}

		fmt.Printf("╚══════════════════════════════════════════════════════╝\n")
		fmt.Printf("\nRefresh: %dms | Kill leader terminal → observe failover\n", refreshMs)

		time.Sleep(time.Duration(refreshMs) * time.Millisecond)
	}
}

func progressBar(current, max, width int) string {
	if max == 0 {
		return strings.Repeat("░", width)
	}
	filled := (current * width) / max
	if filled > width {
		filled = width
	}
	return strings.Repeat("█", filled) + strings.Repeat("░", width-filled)
}

func cmdWatch(addrs []string, refreshMs int) {
	users := []string{"alice", "bob", "charlie"}
	for {
		fmt.Print("\033[2J\033[H")
		fmt.Println("┌──────────────────────────────────────────────────────┐")
		fmt.Println("│           Distributed Rate Limiter — Quota           │")
		fmt.Printf("│  %-52s│\n", time.Now().Format("15:04:05.000"))
		fmt.Println("├────────────────┬──────────┬───────────┬──────────────┤")
		fmt.Println("│  User          │  Limit   │ Remaining │  Reset In    │")
		fmt.Println("├────────────────┼──────────┼───────────┼──────────────┤")

		for _, user := range users {
			args := &ratelimit.GetQuotaArgs{UserId: user}
			reply := &ratelimit.GetQuotaReply{}
			found := false
			for _, addr := range addrs {
				if callNode(addr, "RateLimitServer.GetQuota", args, reply) == nil {
					found = true
					break
				}
			}
			if found && reply.Limit > 0 {
				resetSec := float64(reply.ResetInMs) / 1000.0
				bar := progressBar(reply.Remaining, reply.Limit, 8)
				fmt.Printf("│  %-14s│  %6d  │  %s %3d│  %8.1fs    │\n",
					user, reply.Limit, bar, reply.Remaining, resetSec)
			} else {
				fmt.Printf("│  %-14s│  %-8s│  %-9s│  %-12s│\n", user, "no policy", "-", "-")
			}
		}

		fmt.Println("├──────────────────────────────────────────────────────┤")
		fmt.Print("│  Cluster: ")
		maxTerm := 0
		for i, addr := range addrs {
			s := getNodeStatus(addr)
			if s == nil {
				fmt.Printf("Node%d(✗) ", i)
			} else if s.IsLeader {
				fmt.Printf("Node%d(L★) ", i)
				if s.Term > maxTerm {
					maxTerm = s.Term
				}
			} else {
				fmt.Printf("Node%d(F) ", i)
				if s.Term > maxTerm {
					maxTerm = s.Term
				}
			}
		}
		fmt.Printf(" Term:%d", maxTerm)
		fmt.Println()
		fmt.Println("└──────────────────────────────────────────────────────┘")
		time.Sleep(time.Duration(refreshMs) * time.Millisecond)
	}
}

func cmdSetPolicy(addrs []string, userId string, limit int, window int) {
	args := &ratelimit.SetPolicyArgs{UserId: userId, Limit: limit, WindowSeconds: window}
	reply := &ratelimit.SetPolicyReply{}
	for attempt := 0; attempt < 3; attempt++ {
		for _, addr := range addrs {
			if err := callNode(addr, "RateLimitServer.SetPolicy", args, reply); err != nil {
				continue
			}
			if strings.Contains(reply.Err, "not leader") {
				continue
			}
			if reply.Err != "" {
				fmt.Fprintln(os.Stderr, "Lỗi:", reply.Err)
				return
			}
			fmt.Printf("✓ Policy: user=%-10s  limit=%-5d  window=%ds\n", userId, limit, window)
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	fmt.Fprintln(os.Stderr, "✗ Không tìm thấy leader")
}

func cmdConsume(addrs []string, userId string, cost int) {
	args := &ratelimit.CheckAndConsumeArgs{UserId: userId, Cost: cost}
	reply := &ratelimit.CheckAndConsumeReply{}
	for attempt := 0; attempt < 3; attempt++ {
		for _, addr := range addrs {
			if err := callNode(addr, "RateLimitServer.CheckAndConsume", args, reply); err != nil {
				continue
			}
			if strings.Contains(reply.Err, "not leader") {
				continue
			}
			if reply.Err != "" {
				fmt.Fprintln(os.Stderr, "✗ Lỗi:", reply.Err)
				return
			}
			if reply.Allowed {
				fmt.Printf("✓ allowed=true   remaining=%d\n", reply.Remaining)
			} else {
				fmt.Printf("✗ allowed=false  remaining=%d  (quota exhausted)\n", reply.Remaining)
			}
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	fmt.Fprintln(os.Stderr, "✗ Không kết nối được đến cluster")
}

func cmdGetQuota(addrs []string, userId string) {
	args := &ratelimit.GetQuotaArgs{UserId: userId}
	reply := &ratelimit.GetQuotaReply{}
	for _, addr := range addrs {
		if callNode(addr, "RateLimitServer.GetQuota", args, reply) == nil {
			resetSec := float64(reply.ResetInMs) / 1000.0
			fmt.Printf("user=%-12s  remaining=%-5d  limit=%-5d  reset_in=%.1fs\n",
				userId, reply.Remaining, reply.Limit, resetSec)
			return
		}
	}
	fmt.Fprintln(os.Stderr, "✗ Không kết nối được")
}

func main() {
	clusterFlag := flag.String("cluster", "localhost:8000,localhost:8001,localhost:8002",
		"Comma-separated rate limit addresses")

	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, `CLI cho Distributed Rate Limiter

Commands:
  status                              Cluster status
  watch                               Quota dashboard real-time
  watch-election                      Election monitor real-time
  get-quota  --user NAME
  set-policy --user NAME --limit N --window S
  consume    --user NAME [--cost N]`)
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
	sub := flag.NewFlagSet(cmd, flag.ExitOnError)

	switch cmd {
	case "status":
		cmdStatus(addrs)

	case "watch":
		refresh := sub.Int("refresh", 1000, "ms")
		sub.Parse(flag.Args()[1:])
		cmdWatch(addrs, *refresh)

	case "watch-election":
		refresh := sub.Int("refresh", 300, "ms")
		sub.Parse(flag.Args()[1:])
		cmdWatchElection(addrs, *refresh)

	case "get-quota":
		user := sub.String("user", "alice", "user id")
		sub.Parse(flag.Args()[1:])
		cmdGetQuota(addrs, *user)

	case "set-policy":
		user := sub.String("user", "", "user id")
		limit := sub.Int("limit", 100, "limit")
		window := sub.Int("window", 60, "window seconds")
		sub.Parse(flag.Args()[1:])
		if *user == "" {
			fmt.Fprintln(os.Stderr, "Lỗi: --user bắt buộc")
			os.Exit(1)
		}
		cmdSetPolicy(addrs, *user, *limit, *window)

	case "consume":
		user := sub.String("user", "", "user id")
		cost := sub.Int("cost", 1, "cost")
		sub.Parse(flag.Args()[1:])
		if *user == "" {
			fmt.Fprintln(os.Stderr, "Lỗi: --user bắt buộc")
			os.Exit(1)
		}
		cmdConsume(addrs, *user, *cost)

	default:
		fmt.Fprintf(os.Stderr, "Unknown: %s\n", cmd)
		flag.Usage()
		os.Exit(1)
	}
}
