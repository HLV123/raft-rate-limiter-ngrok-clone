package ratelimit

import (
	"bytes"
	"encoding/gob"
	"log"
	"os"
	"sync"
	"time"
)

type Policy struct {
	Limit         int
	WindowSeconds int
}

type Bucket struct {
	Remaining int
	ResetAt   time.Time
}

// QuotaStore là state machine bên dưới Raft.
// Sau crash recovery, node replay log từ lastApplied+1 để rebuild state.
// Snapshot được lưu mỗi 10 entries để tăng tốc recovery.
type QuotaStore struct {
	mu           sync.Mutex
	policies     map[string]Policy
	buckets      map[string]Bucket
	lastApplied  int    // log index cao nhất đã apply
	snapshotFile string // đường dẫn lưu snapshot
}

type snapshotData struct {
	Policies    map[string]Policy
	Buckets     map[string]Bucket
	LastApplied int
}

var DefaultPolicy = Policy{Limit: 100, WindowSeconds: 60}

func NewQuotaStore(snapshotFile string) *QuotaStore {
	s := &QuotaStore{
		policies:     make(map[string]Policy),
		buckets:      make(map[string]Bucket),
		snapshotFile: snapshotFile,
	}
	s.loadSnapshot()
	return s
}

// Apply xử lý Command từ Raft log.
// logIndex dùng để đảm bảo idempotency: không apply lại entry đã apply.
func (s *QuotaStore) Apply(cmd Command, logIndex int) Result {
	s.mu.Lock()
	if logIndex <= s.lastApplied {
		s.mu.Unlock()
		return Result{Err: "already applied"}
	}
	s.lastApplied = logIndex
	s.mu.Unlock()

	var result Result
	switch cmd.Type {
	case "CONSUME":
		result = s.consume(cmd.UserId, cmd.Cost, cmd.Timestamp)
	case "SET_POLICY":
		result = s.setPolicy(cmd.UserId, cmd.Limit, cmd.WindowSeconds)
	default:
		result = Result{Err: "unknown command: " + cmd.Type}
	}

	// Snapshot mỗi 10 entries để tăng tốc crash recovery.
	s.mu.Lock()
	la := s.lastApplied
	s.mu.Unlock()
	if la > 0 && la%10 == 0 {
		go s.saveSnapshot()
	}

	return result
}

func (s *QuotaStore) consume(userId string, cost int, nowNano int64) Result {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Unix(0, nowNano)
	policy, ok := s.policies[userId]
	if !ok {
		policy = DefaultPolicy
	}

	bucket, exists := s.buckets[userId]
	if !exists || now.After(bucket.ResetAt) {
		bucket = Bucket{
			Remaining: policy.Limit,
			ResetAt:   now.Add(time.Duration(policy.WindowSeconds) * time.Second),
		}
	}

	if bucket.Remaining < cost {
		s.buckets[userId] = bucket
		return Result{Allowed: false, Remaining: bucket.Remaining}
	}

	bucket.Remaining -= cost
	s.buckets[userId] = bucket
	return Result{Allowed: true, Remaining: bucket.Remaining}
}

func (s *QuotaStore) setPolicy(userId string, limit int, windowSeconds int) Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.policies[userId] = Policy{Limit: limit, WindowSeconds: windowSeconds}
	delete(s.buckets, userId)
	return Result{Allowed: true, Remaining: limit}
}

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
	return bucket.Remaining, limit, time.Until(bucket.ResetAt)
}

func (s *QuotaStore) GetLastApplied() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastApplied
}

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
	out := make([]string, 0, len(seen))
	for u := range seen {
		out = append(out, u)
	}
	return out
}

// saveSnapshot ghi state ra disk để crash recovery nhanh hơn.
func (s *QuotaStore) saveSnapshot() {
	s.mu.Lock()
	snap := snapshotData{
		Policies:    make(map[string]Policy, len(s.policies)),
		Buckets:     make(map[string]Bucket, len(s.buckets)),
		LastApplied: s.lastApplied,
	}
	for k, v := range s.policies {
		snap.Policies[k] = v
	}
	for k, v := range s.buckets {
		snap.Buckets[k] = v
	}
	s.mu.Unlock()

	if s.snapshotFile == "" {
		return
	}
	buf := new(bytes.Buffer)
	if err := gob.NewEncoder(buf).Encode(snap); err != nil {
		log.Printf("[QuotaStore] snapshot encode error: %v", err)
		return
	}
	if err := os.WriteFile(s.snapshotFile, buf.Bytes(), 0644); err != nil {
		log.Printf("[QuotaStore] snapshot write error: %v", err)
		return
	}
	log.Printf("[QuotaStore] snapshot saved: lastApplied=%d users=%d",
		snap.LastApplied, len(snap.Policies))
}

// loadSnapshot đọc snapshot từ disk khi startup.
func (s *QuotaStore) loadSnapshot() {
	if s.snapshotFile == "" {
		return
	}
	data, err := os.ReadFile(s.snapshotFile)
	if err != nil {
		return
	}
	var snap snapshotData
	if err := gob.NewDecoder(bytes.NewBuffer(data)).Decode(&snap); err != nil {
		log.Printf("[QuotaStore] snapshot decode error: %v", err)
		return
	}
	s.policies = snap.Policies
	s.buckets = snap.Buckets
	s.lastApplied = snap.LastApplied
	log.Printf("[QuotaStore] ◆ snapshot loaded: lastApplied=%d users=%d",
		s.lastApplied, len(s.policies))
}

func (s *QuotaStore) ForceSnapshot() {
	s.saveSnapshot()
}
