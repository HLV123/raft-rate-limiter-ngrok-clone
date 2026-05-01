package ratelimit

import "encoding/gob"

func init() {
	// Phải register Command với gob để nó có thể được encode/decode
	// khi nằm trong LogEntry.Command (kiểu interface{}).
	// Không register → panic "gob: type not registered for interface"
	// khi leader gửi AppendEntries chứa entries có Command = Command{}.
	gob.Register(Command{})
}

// Command là payload được submit vào Raft log.
// Type: "CONSUME" hoặc "SET_POLICY".
// Timestamp: thời điểm command được tạo — dùng cho window reset
// để deterministic (không dùng time.Now() trong Apply).
type Command struct {
	Type          string // "CONSUME" | "SET_POLICY"
	UserId        string
	Cost          int
	Limit         int
	WindowSeconds int
	Timestamp     int64 // Unix nano, set bởi leader khi append vào log
}

// Result là kết quả trả về sau khi Apply một command.
type Result struct {
	Allowed   bool
	Remaining int
	Err       string
}

// CheckAndConsumeArgs / Reply: Gateway gọi để check + trừ quota.
type CheckAndConsumeArgs struct {
	UserId string
	Cost   int
}

type CheckAndConsumeReply struct {
	Allowed   bool
	Remaining int
	Err       string
}

// GetQuotaArgs / Reply: xem quota hiện tại mà không trừ.
// Linearizable=true: dùng ReadIndex protocol, chậm hơn nhưng đảm bảo không stale.
// Linearizable=false: đọc local store, nhanh nhưng có thể stale nếu node bị partition.
type GetQuotaArgs struct {
	UserId       string
	Linearizable bool // true = linearizable read, false = eventual consistent
}

type GetQuotaReply struct {
	Remaining int
	Limit     int
	ResetInMs int64  // milliseconds đến khi reset
	ReadMode  string // "linearizable" hoặc "eventual"
	Err       string
}

// SetPolicyArgs / Reply: set quota policy cho một user.
type SetPolicyArgs struct {
	UserId        string
	Limit         int
	WindowSeconds int
}

type SetPolicyReply struct {
	Err string
}

// GetClusterStatusArgs / Reply: dùng cho dashboard.
type GetClusterStatusArgs struct{}

type GetClusterStatusReply struct {
	NodeId      int
	IsLeader    bool
	Term        int
	LogLen      int
	CommitIndex int
	LastApplied int    // QuotaStore đã apply đến index nào
	LeaderAddr  string
	State       string
	Err         string
}
