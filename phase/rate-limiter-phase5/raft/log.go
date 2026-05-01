package raft

// LogEntry là một entry trong Raft log.
// Term: term khi entry được tạo (dùng để detect conflict).
// Index: vị trí trong log, bắt đầu từ 1.
// Command: payload gửi từ client (rate limit command).
type LogEntry struct {
	Term    int
	Index   int
	Command interface{} // sẽ là ratelimit.Command sau Phase 3
}
