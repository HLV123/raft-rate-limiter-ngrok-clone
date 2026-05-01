package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"rate-limiter/raft"
	"rate-limiter/ratelimit"
)

func main() {
	// Parse command line flags.
	// Ví dụ: go run main.go --id 0 --port :7000 --peers :7001,:7002
	id := flag.Int("id", 0, "Node ID (0, 1, 2)")
	port := flag.String("port", ":7000", "Port cho Raft RPC (vd: :7000)")
	peersFlag := flag.String("peers", "", "Comma-separated địa chỉ của peers (vd: :7001,:7002)")
	dataDir := flag.String("data", "./data", "Thư mục lưu persistent state")
	flag.Parse()

	if *peersFlag == "" {
		fmt.Fprintln(os.Stderr, "Lỗi: --peers là bắt buộc")
		fmt.Fprintln(os.Stderr, "Ví dụ: go run main.go --id 0 --port :7000 --peers :7001,:7002")
		os.Exit(1)
	}

	// Parse peer addresses.
	peerAddrs := strings.Split(*peersFlag, ",")
	for i, p := range peerAddrs {
		peerAddrs[i] = strings.TrimSpace(p)
	}

	// Xây dựng full peer list: [self, peer1, peer2, ...]
	// Thứ tự phải nhất quán trên tất cả nodes.
	// Convention: node i ở vị trí i trong list.
	allPeers := buildPeerList(*id, *port, peerAddrs)
	raftPort := allPeers[*id]

	// Rate limit server dùng port = raft port + 1000.
	// Node 0: Raft :7000, RateLimit :8000
	// Node 1: Raft :7001, RateLimit :8001
	// Node 2: Raft :7002, RateLimit :8002
	rlPeers := buildRateLimitPeers(allPeers)
	rlPort := rlPeers[*id]

	// Tạo data directory nếu chưa có.
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("Không tạo được data dir %s: %v", *dataDir, err)
	}

	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.Printf("=== Distributed Rate Limiter ===")
	log.Printf("Node ID    : %d", *id)
	log.Printf("Raft Port  : %s", raftPort)
	log.Printf("API Port   : %s", rlPort)
	log.Printf("All Peers  : %v", allPeers)
	log.Printf("Data Dir   : %s", *dataDir)
	log.Printf("================================")

	// Tạo channel để Raft gửi committed entries lên state machine.
	applyCh := make(chan raft.ApplyMsg, 100)

	// Tạo Raft node.
	rf := raft.NewRaft(allPeers, *id, *dataDir, applyCh)

	// Tạo Rate Limit server.
	snapshotFile := filepath.Join(*dataDir, fmt.Sprintf("node-%d.snapshot", *id))
	server := ratelimit.NewServer(*id, rf, rlPeers, snapshotFile)

	// Bắt đầu apply loop: nhận committed entries từ Raft và apply vào QuotaStore.
	server.StartApplyLoop(applyCh)

	// Start Raft RPC server.
	_, err := rf.Start(raftPort)
	if err != nil {
		log.Fatalf("Không start được Raft server: %v", err)
	}

	// Start Rate Limit RPC server.
	_, err = server.StartRPCServer(rlPort)
	if err != nil {
		log.Fatalf("Không start được RateLimit server: %v", err)
	}

	// Thử kết nối đến peers (retry trong background).
	rf.ConnectToPeers()

	log.Printf("[Node %d] Cluster ready. Đang chờ leader election...", *id)
	log.Printf("[Node %d] Dùng Ctrl+C để dừng node", *id)

	// Chờ signal dừng (Ctrl+C).
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	log.Printf("[Node %d] Nhận shutdown signal, dừng node...", *id)
	server.GetStore().ForceSnapshot()
	rf.Kill()
}

// buildPeerList xây dựng list peer address theo thứ tự node ID.
// Node i luôn ở vị trí i.
func buildPeerList(myId int, myPort string, peerAddrs []string) []string {
	// Tổng số nodes = 1 (mình) + len(peers)
	total := 1 + len(peerAddrs)
	peers := make([]string, total)

	// Điền địa chỉ của chính mình.
	peers[myId] = normalizeAddr(myPort)

	// Điền địa chỉ của peers.
	// Peers được đánh số: các id còn lại theo thứ tự tăng dần.
	peerIdx := 0
	for i := 0; i < total; i++ {
		if i == myId {
			continue
		}
		if peerIdx < len(peerAddrs) {
			peers[i] = normalizeAddr(peerAddrs[peerIdx])
			peerIdx++
		}
	}

	return peers
}

// buildRateLimitPeers tạo list rate limit port từ raft ports.
// Rate limit port = raft port number + 1000.
func buildRateLimitPeers(raftPeers []string) []string {
	rlPeers := make([]string, len(raftPeers))
	for i, addr := range raftPeers {
		rlPeers[i] = shiftPort(addr, 1000)
	}
	return rlPeers
}

// normalizeAddr đảm bảo địa chỉ có dạng "host:port".
// Nếu chỉ có ":port" → "localhost:port".
func normalizeAddr(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "localhost" + addr
	}
	return addr
}

// shiftPort tăng port number của một địa chỉ lên delta.
// "localhost:7000" → "localhost:8000" với delta=1000.
func shiftPort(addr string, delta int) string {
	lastColon := strings.LastIndex(addr, ":")
	if lastColon < 0 {
		return addr
	}
	host := addr[:lastColon]
	portStr := addr[lastColon+1:]
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	return fmt.Sprintf("%s:%d", host, port+delta)
}
