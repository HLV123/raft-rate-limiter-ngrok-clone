package ratelimit

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"

	"rate-limiter/raft"
)

// Server là lớp rate limit nằm trên Raft.
// Mỗi node chạy một Server instance.
// Khi gateway gọi CheckAndConsume:
//  1. Server forward đến leader (nếu mình không phải leader)
//  2. Leader submit command vào Raft log
//  3. Khi commit (majority ack), apply vào QuotaStore
//  4. Trả kết quả về gateway
type Server struct {
	mu       sync.Mutex
	nodeId   int
	raft     *raft.Raft
	store    *QuotaStore
	peers    []string // địa chỉ của tất cả nodes (rate limit port)
	leaderMu sync.RWMutex
	leaderAddr string // địa chỉ leader hiện tại (để forward)

	// pendingCmds: map từ log index → channel chờ result.
	// Khi applier apply index đó, gửi result vào channel.
	pendingMu  sync.Mutex
	pendingCmds map[int]chan Result
}

// NewServer tạo rate limit server mới.
// snapshotFile: đường dẫn lưu QuotaStore snapshot để crash recovery.
func NewServer(nodeId int, raftNode *raft.Raft, peers []string, snapshotFile string) *Server {
	s := &Server{
		nodeId:      nodeId,
		raft:        raftNode,
		store:       NewQuotaStore(snapshotFile),
		peers:       peers,
		pendingCmds: make(map[int]chan Result),
	}
	return s
}

// StartApplyLoop chạy background goroutine nhận committed entries từ Raft
// và apply vào QuotaStore.
// Phase 4: pass logIndex vào Apply để đảm bảo idempotency khi replay log
// sau crash recovery.
func (s *Server) StartApplyLoop(applyCh <-chan raft.ApplyMsg) {
	go func() {
		for msg := range applyCh {
			if !msg.CommandValid {
				continue
			}

			cmd, ok := msg.Command.(Command)
			if !ok {
				log.Printf("[Server %d] ERROR: unknown command type at index=%d",
					s.nodeId, msg.CommandIndex)
				continue
			}

			// Pass CommandIndex để QuotaStore đảm bảo idempotency.
			result := s.store.Apply(cmd, msg.CommandIndex)

			if result.Err == "already applied" {
				// Node đã apply entry này trước khi crash → skip silently.
				// Vẫn cần notify pending nếu có (unlikely nhưng safe).
			} else {
				log.Printf("[Server %d] applied index=%d cmd=%s user=%s → allowed=%v remaining=%d",
					s.nodeId, msg.CommandIndex, cmd.Type, cmd.UserId,
					result.Allowed, result.Remaining)
			}

			// Thông báo cho pending request nếu có (chỉ leader có pending).
			s.pendingMu.Lock()
			if ch, ok := s.pendingCmds[msg.CommandIndex]; ok {
				ch <- result
				delete(s.pendingCmds, msg.CommandIndex)
			}
			s.pendingMu.Unlock()
		}
	}()
}

// submitAndWait submit command vào Raft và chờ cho đến khi commit.
// Timeout sau 5 giây nếu không commit được (ví dụ: mất quorum).
func (s *Server) submitAndWait(cmd Command) (Result, error) {
	cmd.Timestamp = time.Now().UnixNano()

	index, _, isLeader := s.raft.Submit(cmd)
	if !isLeader {
		return Result{}, fmt.Errorf("not leader")
	}

	// Đăng ký channel chờ kết quả.
	ch := make(chan Result, 1)
	s.pendingMu.Lock()
	s.pendingCmds[index] = ch
	s.pendingMu.Unlock()

	// Chờ apply hoặc timeout.
	select {
	case result := <-ch:
		return result, nil
	case <-time.After(5 * time.Second):
		// Cleanup pending entry.
		s.pendingMu.Lock()
		delete(s.pendingCmds, index)
		s.pendingMu.Unlock()
		return Result{}, fmt.Errorf("timeout waiting for commit")
	}
}

// --- RPC Handlers (được gateway gọi) ---

// CheckAndConsume: kiểm tra và trừ quota cho userId.
// Nếu node này không phải leader → forward đến leader.
func (s *Server) CheckAndConsume(args *CheckAndConsumeArgs, reply *CheckAndConsumeReply) error {
	_, isLeader := s.raft.GetState()

	if !isLeader {
		// Forward đến leader.
		return s.forwardToLeader("RateLimitServer.CheckAndConsume", args, reply)
	}

	cmd := Command{
		Type:   "CONSUME",
		UserId: args.UserId,
		Cost:   args.Cost,
	}

	result, err := s.submitAndWait(cmd)
	if err != nil {
		reply.Err = err.Error()
		return nil
	}

	reply.Allowed = result.Allowed
	reply.Remaining = result.Remaining
	return nil
}

// GetQuota: xem quota mà không trừ.
//
// Có 2 mode tùy theo args.Linearizable:
//
// Mode 1 — Eventual Consistent (mặc định, args.Linearizable=false):
//   Đọc trực tiếp từ local QuotaStore. Nhanh (< 1ms) nhưng có thể stale.
//   Scenario stale: leader cũ bị partition, client đọc từ đó sẽ thấy data cũ.
//   Dùng cho: dashboard, monitoring — không cần đảm bảo strict consistency.
//
// Mode 2 — Linearizable Read (args.Linearizable=true):
//   Dùng ReadIndex protocol (Raft paper §6.4):
//   1. Leader ghi lại readIndex = commitIndex hiện tại
//   2. Gửi heartbeat đến majority để xác nhận vẫn là leader
//   3. Đợi lastApplied >= readIndex
//   4. Đọc state machine
//   Đảm bảo: nếu write W xảy ra trước read R, thì R thấy W.
//   Dùng cho: client cần biết chính xác quota còn lại sau một write.
func (s *Server) GetQuota(args *GetQuotaArgs, reply *GetQuotaReply) error {
	if !args.Linearizable {
		// Mode 1: eventual consistent, đọc local store.
		remaining, limit, resetIn := s.store.GetQuota(args.UserId)
		reply.Remaining = remaining
		reply.Limit = limit
		reply.ResetInMs = resetIn.Milliseconds()
		reply.ReadMode = "eventual"
		return nil
	}

	// Mode 2: linearizable read.
	_, isLeader := s.raft.GetState()
	if !isLeader {
		// Forward đến leader.
		return s.forwardToLeader("RateLimitServer.GetQuota", args, reply)
	}

	// Bước 1+2+3: ReadIndex — xác nhận leadership và lấy safe readIndex.
	readIndex, err := s.raft.ReadIndex()
	if err != nil {
		reply.Err = err.Error()
		return nil
	}

	// Bước 4: đợi state machine apply đến readIndex.
	if err := s.raft.WaitApplied(readIndex, 3*time.Second); err != nil {
		reply.Err = err.Error()
		return nil
	}

	// Bước 5: đọc state machine — đảm bảo linearizable.
	remaining, limit, resetIn := s.store.GetQuota(args.UserId)
	reply.Remaining = remaining
	reply.Limit = limit
	reply.ResetInMs = resetIn.Milliseconds()
	reply.ReadMode = "linearizable"
	return nil
}

// SetPolicy: cài đặt quota policy cho userId.
func (s *Server) SetPolicy(args *SetPolicyArgs, reply *SetPolicyReply) error {
	_, isLeader := s.raft.GetState()

	if !isLeader {
		return s.forwardToLeader("RateLimitServer.SetPolicy", args, reply)
	}

	cmd := Command{
		Type:          "SET_POLICY",
		UserId:        args.UserId,
		Limit:         args.Limit,
		WindowSeconds: args.WindowSeconds,
	}

	_, err := s.submitAndWait(cmd)
	if err != nil {
		reply.Err = err.Error()
	}
	return nil
}

// GetClusterStatus: trả về thông tin cluster cho dashboard.
func (s *Server) GetClusterStatus(args *GetClusterStatusArgs, reply *GetClusterStatusReply) error {
	term, isLeader, leaderAddr, logLen, commitIndex, state := s.raft.GetFullState()
	reply.NodeId = s.nodeId
	reply.IsLeader = isLeader
	reply.Term = term
	reply.LogLen = logLen
	reply.CommitIndex = commitIndex
	reply.LeaderAddr = leaderAddr
	reply.State = state
	reply.LastApplied = s.store.GetLastApplied()
	return nil
}

// forwardToLeader forward RPC đến leader.
// Đây là cơ chế đơn giản: thử từng peer cho đến khi tìm được leader.
// Production system sẽ cache leader address và redirect trực tiếp.
func (s *Server) forwardToLeader(method string, args interface{}, reply interface{}) error {
	for i, addr := range s.peers {
		if i == s.nodeId {
			continue // bỏ qua chính mình vì đã biết mình không phải leader
		}

		client, err := rpc.Dial("tcp", addr)
		if err != nil {
			continue
		}
		defer client.Close()

		err = client.Call(method, args, reply)
		if err != nil {
			continue
		}

		// Kiểm tra nếu reply có Err field = "not leader" thì thử node tiếp theo.
		// Dùng type switch vì reply là interface{}.
		switch r := reply.(type) {
		case *CheckAndConsumeReply:
			if r.Err == "not leader" {
				continue
			}
		case *SetPolicyReply:
			if r.Err == "not leader" {
				continue
			}
		}

		return nil
	}
	return fmt.Errorf("no leader found in cluster")
}

// GetStore trả về QuotaStore để caller có thể gọi ForceSnapshot khi shutdown.
func (s *Server) GetStore() *QuotaStore {
	return s.store
}

// StartRPCServer đăng ký RPC handlers và bắt đầu lắng nghe.
func (s *Server) StartRPCServer(addr string) (net.Listener, error) {
	server := rpc.NewServer()
	// Đăng ký với tên "RateLimitServer" để gateway biết gọi.
	if err := server.RegisterName("RateLimitServer", s); err != nil {
		return nil, fmt.Errorf("register RateLimitServer: %w", err)
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(conn)
		}
	}()

	log.Printf("[Server %d] RateLimitServer listening on %s", s.nodeId, addr)
	return listener, nil
}
