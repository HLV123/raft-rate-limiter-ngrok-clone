package raft

// RequestVoteArgs là args Candidate gửi khi xin vote.
// Term: term của candidate.
// CandidateId: index của candidate trong peers list.
// LastLogIndex, LastLogTerm: dùng để đảm bảo "election restriction"
// — chỉ vote cho candidate có log ít nhất bằng mình.
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int  // term hiện tại của server nhận vote, để candidate update
	VoteGranted bool // true nếu đồng ý vote
}

// AppendEntriesArgs dùng cho cả heartbeat (Entries rỗng) lẫn log replication.
// PrevLogIndex, PrevLogTerm: consistency check — follower từ chối nếu không khớp.
// LeaderCommit: leader báo cho follower biết đến index nào đã commit.
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int  // term của follower, để leader phát hiện nếu bị stale
	Success bool // true nếu follower chấp nhận entries
}
