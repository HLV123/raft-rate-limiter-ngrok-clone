package ratelimit

import (
	"sync"
	"time"
)

// Policy định nghĩa rate limit cho một user.
type Policy struct {
	Limit         int // max requests per window
	WindowSeconds int // window duration
}

// Bucket lưu trạng thái quota hiện tại của một user.
type Bucket struct {
	Remaining int
	ResetAt   time.Time
}

// QuotaStore là state machine bên dưới Raft.
// Mỗi node có một instance riêng, nhưng vì tất cả apply cùng log
// theo cùng thứ tự, state sẽ identical trên mọi node.
type QuotaStore struct {
	mu       sync.Mutex
	policies map[string]Policy // userId → policy
	buckets  map[string]Bucket // userId → current bucket
}

// DefaultPolicy áp dụng khi user chưa có policy riêng.
var DefaultPolicy = Policy{
	Limit:         100,
	WindowSeconds: 60,
}

func NewQuotaStore() *QuotaStore {
	return &QuotaStore{
		policies: make(map[string]Policy),
		buckets:  make(map[string]Bucket),
	}
}

// Apply xử lý một Command từ Raft log và cập nhật state.
// QUAN TRỌNG: Apply phải deterministic — cùng command cho cùng kết quả.
// Đây là lý do ta dùng cmd.Timestamp thay vì time.Now() cho window reset.
func (s *QuotaStore) Apply(cmd Command) Result {
	switch cmd.Type {
	case "CONSUME":
		return s.consume(cmd.UserId, cmd.Cost, cmd.Timestamp)
	case "SET_POLICY":
		return s.setPolicy(cmd.UserId, cmd.Limit, cmd.WindowSeconds)
	default:
		return Result{Err: "unknown command type: " + cmd.Type}
	}
}

// consume trừ quota của userId đi cost đơn vị.
// Nếu không đủ quota → trả về Allowed=false.
// Nếu window đã hết → reset bucket trước khi check.
func (s *QuotaStore) consume(userId string, cost int, nowNano int64) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Unix(0, nowNano)

	policy, ok := s.policies[userId]
	if !ok {
		policy = DefaultPolicy
	}

	bucket, exists := s.buckets[userId]

	// Reset bucket nếu window đã hết hoặc bucket chưa tồn tại.
	if !exists || now.After(bucket.ResetAt) {
		bucket = Bucket{
			Remaining: policy.Limit,
			ResetAt:   now.Add(time.Duration(policy.WindowSeconds) * time.Second),
		}
	}

	if bucket.Remaining < cost {
		s.buckets[userId] = bucket // lưu lại bucket dù không trừ được
		return Result{Allowed: false, Remaining: bucket.Remaining}
	}

	bucket.Remaining -= cost
	s.buckets[userId] = bucket
	return Result{Allowed: true, Remaining: bucket.Remaining}
}

// setPolicy cài đặt quota policy cho userId.
// Reset bucket ngay lập tức với policy mới.
func (s *QuotaStore) setPolicy(userId string, limit int, windowSeconds int) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.policies[userId] = Policy{Limit: limit, WindowSeconds: windowSeconds}
	// Reset bucket để policy mới có hiệu lực ngay.
	delete(s.buckets, userId)
	return Result{Allowed: true, Remaining: limit}
}

// GetQuota đọc quota hiện tại mà không thay đổi state.
// Thread-safe read.
func (s *QuotaStore) GetQuota(userId string) (remaining int, limit int, resetIn time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	policy, ok := s.policies[userId]
	if !ok {
		policy = DefaultPolicy
	}
	limit = policy.Limit

	bucket, exists := s.buckets[userId]
	if !exists || time.Now().After(bucket.ResetAt) {
		return policy.Limit, policy.Limit, 0
	}

	remaining = bucket.Remaining
	resetIn = time.Until(bucket.ResetAt)
	return
}

// GetAllUsers trả về list user hiện có (dùng cho dashboard).
func (s *QuotaStore) GetAllUsers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	seen := make(map[string]bool)
	for u := range s.policies {
		seen[u] = true
	}
	for u := range s.buckets {
		seen[u] = true
	}
	users := make([]string, 0, len(seen))
	for u := range seen {
		users = append(users, u)
	}
	return users
}
