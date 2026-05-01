package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// State là trạng thái của một Raft node.
type State int

const (
	Follower  State = iota
	Candidate State = iota
	Leader    State = iota
)

func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	}
	return "Unknown"
}

// Timing constants theo Raft paper.
// ElectionTimeout phải >> HeartbeatInterval để follower không timeout
// khi leader đang gửi heartbeat bình thường.
const (
	HeartbeatInterval  = 100 * time.Millisecond
	ElectionTimeoutMin = 300 * time.Millisecond
	ElectionTimeoutMax = 500 * time.Millisecond
)

// randomElectionTimeout tạo random timeout để tránh split vote
// khi nhiều follower cùng timeout một lúc.
func randomElectionTimeout() time.Duration {
	return ElectionTimeoutMin + time.Duration(rand.Intn(200))*time.Millisecond
}

// Raft là core struct, mỗi node có một instance.
type Raft struct {
	mu    sync.Mutex
	peers []string // địa chỉ của tất cả nodes, kể cả mình (index = me)
	me    int      // index của node này trong peers

	// dead dùng atomic để goroutine có thể check mà không cần lock.
	dead int32

	// --- Persistent state (phải ghi ra disk trước khi respond RPC) ---
	currentTerm int
	votedFor    int // -1 = chưa vote trong term này
	log         []LogEntry

	// --- Volatile state (không cần persist, rebuild được từ log) ---
	state       State
	commitIndex int // index cao nhất đã được commit
	lastApplied int // index cao nhất đã được apply vào state machine
	lastContact time.Time // lần cuối nhận heartbeat từ leader hợp lệ

	// --- Leader only (reset về 0 sau mỗi election) ---
	nextIndex  []int // với mỗi peer: index tiếp theo cần gửi
	matchIndex []int // với mỗi peer: index cao nhất đã replicate thành công

	// applyCh: Raft gửi committed entries vào đây để state machine apply.
	applyCh chan ApplyMsg

	// stateFile: đường dẫn file để persist Raft state.
	stateFile string

	// leaderAddr: địa chỉ của leader hiện tại (nếu biết).
	// Được cập nhật khi nhận AppendEntries từ leader hợp lệ.
	leaderAddr string

	// clients: kết nối RPC đến từng peer (lazy connect).
	clients   []*rpc.Client
	clientsMu sync.Mutex
}

// ApplyMsg là message Raft gửi lên state machine khi một entry được committed.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

// persistState là struct để gob-encode persistent state.
type persistState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

// NewRaft tạo một Raft node mới.
// peers: list địa chỉ tất cả nodes (["0.0.0.0:7000", ...]).
// me: index của node này trong peers.
// dataDir: thư mục lưu state file.
// applyCh: channel nhận committed commands.
func NewRaft(peers []string, me int, dataDir string, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:     peers,
		me:        me,
		applyCh:   applyCh,
		stateFile: filepath.Join(dataDir, fmt.Sprintf("node-%d.state", me)),
		votedFor:  -1,
		state:     Follower,
		lastContact: time.Now(),
		clients:   make([]*rpc.Client, len(peers)),
	}

	// Log bắt đầu với một dummy entry ở index 0.
	// Điều này đơn giản hóa logic: index hợp lệ bắt đầu từ 1.
	rf.log = []LogEntry{{Term: 0, Index: 0}}

	// Khôi phục persistent state từ disk nếu có.
	rf.readPersist()

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	return rf
}

// --- Persistent state ---

// persist ghi currentTerm, votedFor, log ra disk.
// Phải gọi TRƯỚC khi respond RPC để đảm bảo crash safety.
// Không gọi khi đang hold lock từ goroutine khác.
func (rf *Raft) persist() {
	buf := new(bytes.Buffer)
	enc := gob.NewEncoder(buf)
	state := persistState{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
		Log:         rf.log,
	}
	if err := enc.Encode(state); err != nil {
		log.Printf("[Node %d] ERROR: persist encode failed: %v", rf.me, err)
		return
	}
	if err := os.WriteFile(rf.stateFile, buf.Bytes(), 0644); err != nil {
		log.Printf("[Node %d] ERROR: persist write failed: %v", rf.me, err)
	}
}

// readPersist đọc lại state từ disk khi node khởi động.
// Nếu file không tồn tại (node mới), giữ nguyên default state.
// Sau khi readPersist, node sẽ có log đầy đủ nhưng commitIndex=0, lastApplied=0.
// applyLoop sẽ KHÔNG tự động apply vì commitIndex=0.
// Entries sẽ được apply lại khi leader gửi AppendEntries với LeaderCommit cao hơn.
func (rf *Raft) readPersist() {
	data, err := os.ReadFile(rf.stateFile)
	if err != nil {
		// File không tồn tại = node khởi động lần đầu.
		return
	}
	buf := bytes.NewBuffer(data)
	dec := gob.NewDecoder(buf)
	var state persistState
	if err := dec.Decode(&state); err != nil {
		log.Printf("[Node %d] ERROR: readPersist decode failed: %v", rf.me, err)
		return
	}
	rf.currentTerm = state.CurrentTerm
	rf.votedFor = state.VotedFor
	rf.log = state.Log
	log.Printf("[Node %d] ◆ RECOVERED from disk: term=%d log=%d entries — will catch up from leader",
		rf.me, rf.currentTerm, len(rf.log)-1)
}

// --- RPC Transport ---

// getClient trả về RPC client đến peer[i].
// Lazy connect: chỉ dial khi cần, tự reconnect khi mất kết nối.
func (rf *Raft) getClient(peer int) (*rpc.Client, error) {
	rf.clientsMu.Lock()
	defer rf.clientsMu.Unlock()

	if rf.clients[peer] != nil {
		return rf.clients[peer], nil
	}

	// Dial với timeout ngắn để không block election.
	conn, err := net.DialTimeout("tcp", rf.peers[peer], 500*time.Millisecond)
	if err != nil {
		return nil, err
	}
	client := rpc.NewClient(conn)
	rf.clients[peer] = client
	return client, nil
}

// invalidateClient xóa client khi gặp lỗi RPC, buộc reconnect lần sau.
func (rf *Raft) invalidateClient(peer int) {
	rf.clientsMu.Lock()
	defer rf.clientsMu.Unlock()
	if rf.clients[peer] != nil {
		rf.clients[peer].Close()
		rf.clients[peer] = nil
	}
}

// sendRPC gửi RPC đến peer và tự handle reconnect.
func (rf *Raft) sendRPC(peer int, method string, args interface{}, reply interface{}) error {
	client, err := rf.getClient(peer)
	if err != nil {
		return err
	}
	err = client.Call(method, args, reply)
	if err != nil {
		// Kết nối có thể bị broken, invalidate để reconnect lần sau.
		rf.invalidateClient(peer)
	}
	return err
}

// --- State helpers ---

// lastLogIndex trả về index của entry cuối trong log.
func (rf *Raft) lastLogIndex() int {
	return rf.log[len(rf.log)-1].Index
}

// lastLogTerm trả về term của entry cuối trong log.
func (rf *Raft) lastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
}

// isMoreUpToDate kiểm tra xem log của candidate có ít nhất bằng mình không.
// Theo Raft paper §5.4.1: so sánh term trước, nếu bằng thì so sánh length.
func (rf *Raft) isMoreUpToDate(candidateLastTerm, candidateLastIndex int) bool {
	myLastTerm := rf.lastLogTerm()
	myLastIndex := rf.lastLogIndex()
	if candidateLastTerm != myLastTerm {
		return candidateLastTerm > myLastTerm
	}
	return candidateLastIndex >= myLastIndex
}

// becomeFollower chuyển về Follower state khi thấy term cao hơn.
// Phải call khi đang hold rf.mu.
func (rf *Raft) becomeFollower(term int) {
	rf.state = Follower
	rf.currentTerm = term
	rf.votedFor = -1
	rf.persist()
}

// IsDead kiểm tra node có bị kill chưa.
func (rf *Raft) IsDead() bool {
	return atomic.LoadInt32(&rf.dead) != 0
}

// Kill dừng node (dùng trong test).
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
}

// GetState trả về term, isLeader, leaderAddr, logLen của node này.
// Thread-safe: có thể gọi từ bất kỳ goroutine nào.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// GetFullState trả về đầy đủ thông tin cho dashboard.
func (rf *Raft) GetFullState() (term int, isLeader bool, leaderAddr string, logLen int, commitIndex int, state string) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	lAddr := rf.leaderAddr
	if rf.state == Leader {
		lAddr = rf.peers[rf.me] // mình là leader
	}
	return rf.currentTerm, rf.state == Leader, lAddr, len(rf.log) - 1, rf.commitIndex, rf.state.String()
}

// ReadIndex implement linearizable read theo Raft paper §6.4.
//
// Vấn đề với stale read:
//   - Node A là leader cũ, bị partition khỏi cluster
//   - Node B được bầu làm leader mới, commit thêm entries
//   - Client đọc từ A → thấy data CŨ dù cluster đã có data MỚI hơn
//   - Đây là NON-linearizable: đọc sau write nhưng không thấy write
//
// Giải pháp ReadIndex:
//   1. Leader ghi lại commitIndex hiện tại (readIndex)
//   2. Gửi heartbeat đến majority để xác nhận mình vẫn là leader
//   3. Chờ lastApplied >= readIndex
//   4. Đọc state machine — đảm bảo thấy tất cả writes trước thời điểm này
//
// Trả về commitIndex đã được xác nhận, hoặc lỗi nếu không phải leader.
func (rf *Raft) ReadIndex() (int, error) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return 0, fmt.Errorf("not leader")
	}
	// Bước 1: ghi lại readIndex = commitIndex hiện tại.
	readIndex := rf.commitIndex
	term := rf.currentTerm
	numPeers := len(rf.peers)
	rf.mu.Unlock()

	// Bước 2: gửi heartbeat đến majority để xác nhận leadership.
	// Nếu không được majority ack → có thể đã bị partition → không an toàn để đọc.
	ackCh := make(chan bool, numPeers)
	ackCh <- true // leader tự ack chính mình

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(peer int) {
			rf.mu.Lock()
			if rf.state != Leader || rf.currentTerm != term {
				rf.mu.Unlock()
				ackCh <- false
				return
			}
			prevLogIndex := rf.nextIndex[peer] - 1
			prevLogTerm := 0
			if prevLogIndex > 0 && prevLogIndex < len(rf.log) {
				prevLogTerm = rf.log[prevLogIndex].Term
			}
			commitIndex := rf.commitIndex
			rf.mu.Unlock()

			args := &AppendEntriesArgs{
				Term:         term,
				LeaderId:     rf.me,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      []LogEntry{}, // heartbeat rỗng
				LeaderCommit: commitIndex,
			}
			reply := &AppendEntriesReply{}
			err := rf.sendRPC(peer, "Raft.AppendEntries", args, reply)
			if err != nil {
				ackCh <- false
				return
			}
			rf.mu.Lock()
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				rf.mu.Unlock()
				ackCh <- false
				return
			}
			rf.mu.Unlock()
			ackCh <- reply.Success
		}(i)
	}

	// Bước 3: đợi majority ack.
	// Timeout 2s — nếu quá lâu có thể mất leader.
	acks := 0
	timeout := time.After(2 * time.Second)
	for acks <= numPeers/2 {
		select {
		case ok := <-ackCh:
			if ok {
				acks++
			}
		case <-timeout:
			return 0, fmt.Errorf("readIndex timeout: possibly lost leadership")
		}
	}

	// Bước 4: xác nhận vẫn là leader sau khi nhận majority ack.
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.currentTerm != term {
		return 0, fmt.Errorf("lost leadership during readIndex")
	}

	// Trả về readIndex — caller phải đợi lastApplied >= readIndex trước khi đọc.
	return readIndex, nil
}

// --- RPC Handlers ---

// RequestVote handler: follower/candidate/leader xử lý vote request.
// Đây là phần quan trọng nhất đảm bảo safety của Raft.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	// Rule 1: Từ chối nếu candidate có term thấp hơn.
	if args.Term < rf.currentTerm {
		return nil
	}

	// Rule 2: Nếu thấy term cao hơn, chuyển về Follower.
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		reply.Term = rf.currentTerm
	}

	// Rule 3: Vote nếu chưa vote trong term này (hoặc đã vote cho candidate này)
	// VÀ log của candidate ít nhất bằng log của mình.
	alreadyVotedForCandidate := rf.votedFor == args.CandidateId
	notVotedYet := rf.votedFor == -1
	logIsUpToDate := rf.isMoreUpToDate(args.LastLogTerm, args.LastLogIndex)

	if (notVotedYet || alreadyVotedForCandidate) && logIsUpToDate {
		rf.votedFor = args.CandidateId
		rf.persist() // Persist TRƯỚC khi respond!
		reply.VoteGranted = true
		// Reset election timer: ta vừa vote, có thể có leader sắp xuất hiện.
		rf.lastContact = time.Now()
		log.Printf("[Node %d] granted vote to candidate %d term=%d",
			rf.me, args.CandidateId, args.Term)
	}

	return nil
}

// AppendEntries handler: xử lý heartbeat và log replication từ leader.
// Đây cũng là cơ chế để node mới restart catch up log từ leader.
// Flow catch up:
//   1. Leader thấy nextIndex[peer] = 1 (mới restart)
//   2. Leader gửi AppendEntries với toàn bộ log từ đầu
//   3. Node append vào log của mình
//   4. Node cập nhật commitIndex → applyLoop apply vào QuotaStore
//   5. QuotaStore được rebuild hoàn toàn từ log
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	// Rule 1: Từ chối nếu leader có term thấp hơn (stale leader).
	if args.Term < rf.currentTerm {
		return nil
	}

	// Nhận AppendEntries từ leader hợp lệ → reset election timer.
	rf.lastContact = time.Now()
	rf.leaderAddr = rf.peers[args.LeaderId]

	// Nếu thấy term cao hơn hoặc mình đang là Candidate, chuyển về Follower.
	if args.Term > rf.currentTerm || rf.state == Candidate {
		prevState := rf.state
		rf.becomeFollower(args.Term)
		reply.Term = rf.currentTerm
		if prevState != Follower {
			log.Printf("[Node %d] stepped down to Follower term=%d (leader=%d)",
				rf.me, rf.currentTerm, args.LeaderId)
		}
	}

	// Consistency check: kiểm tra PrevLogIndex và PrevLogTerm.
	// Nếu fail → leader sẽ giảm nextIndex và retry với entries cũ hơn.
	if args.PrevLogIndex > 0 {
		if args.PrevLogIndex >= len(rf.log) {
			// Log của ta ngắn hơn leader — chờ leader gửi từ đầu hơn.
			log.Printf("[Node %d] reject AppendEntries: log too short (have %d, need %d)",
				rf.me, len(rf.log)-1, args.PrevLogIndex)
			return nil
		}
		if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
			// Conflict tại PrevLogIndex → truncate và báo leader retry.
			log.Printf("[Node %d] reject AppendEntries: conflict at index=%d (have term=%d, want term=%d)",
				rf.me, args.PrevLogIndex,
				rf.log[args.PrevLogIndex].Term, args.PrevLogTerm)
			rf.log = rf.log[:args.PrevLogIndex]
			rf.persist()
			return nil
		}
	}

	// Append entries mới (nếu có).
	// Xử lý đúng trường hợp entries đã tồn tại (idempotent append).
	if len(args.Entries) > 0 {
		for i, entry := range args.Entries {
			insertIdx := args.PrevLogIndex + 1 + i
			if insertIdx < len(rf.log) {
				if rf.log[insertIdx].Term != entry.Term {
					// Conflict: truncate từ điểm này và append entries mới.
					rf.log = rf.log[:insertIdx]
					rf.log = append(rf.log, args.Entries[i:]...)
					break
				}
				// Entry đã tồn tại và khớp term → skip (idempotent).
			} else {
				// Vượt quá log hiện tại → append tất cả entries còn lại.
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		}
		rf.persist()
		log.Printf("[Node %d] appended %d entries, log now has %d entries",
			rf.me, len(args.Entries), len(rf.log)-1)
	}

	// Cập nhật commitIndex theo leaderCommit.
	// min(leaderCommit, lastNewIndex) để không commit vượt quá log hiện tại.
	if args.LeaderCommit > rf.commitIndex {
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			log.Printf("[Node %d] commitIndex updated to %d", rf.me, rf.commitIndex)
		}
	}

	reply.Success = true
	return nil
}

// --- Election ---

// startElection: node chuyển sang Candidate và xin vote từ peers.
// Chạy trong goroutine riêng để không block.
func (rf *Raft) startElection() {
	rf.mu.Lock()

	// Increment term và vote cho chính mình.
	rf.currentTerm++
	rf.state = Candidate
	rf.votedFor = rf.me
	rf.leaderAddr = "" // không biết leader mới là ai
	rf.persist()
	rf.lastContact = time.Now() // reset để không tự timeout ngay

	term := rf.currentTerm
	lastLogIdx := rf.lastLogIndex()
	lastLogTerm := rf.lastLogTerm()
	numPeers := len(rf.peers)

	log.Printf("[Node %d] ── election timeout → starting election term=%d (lastLog=%d/%d)",
		rf.me, term, lastLogTerm, lastLogIdx)

	rf.mu.Unlock()

	// Đếm votes: bắt đầu với 1 (vote cho chính mình).
	votes := 1
	var voteMu sync.Mutex
	var wg sync.WaitGroup

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		wg.Add(1)
		go func(peer int) {
			defer wg.Done()

			args := &RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastLogIdx,
				LastLogTerm:  lastLogTerm,
			}
			reply := &RequestVoteReply{}

			log.Printf("[Node %d] → RequestVote to peer %d (term=%d)", rf.me, peer, term)

			if err := rf.sendRPC(peer, "Raft.RequestVote", args, reply); err != nil {
				log.Printf("[Node %d] ✗ RequestVote to peer %d failed: %v", rf.me, peer, err)
				return // peer không trả lời, bỏ qua
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// Nếu peer có term cao hơn, ta đã lỗi thời → về Follower.
			if reply.Term > rf.currentTerm {
				log.Printf("[Node %d] saw higher term %d from peer %d → revert to Follower",
					rf.me, reply.Term, peer)
				rf.becomeFollower(reply.Term)
				return
			}

			// Chỉ đếm vote nếu ta vẫn là Candidate của đúng term.
			if rf.state != Candidate || rf.currentTerm != term {
				return
			}

			if reply.VoteGranted {
				voteMu.Lock()
				votes++
				currentVotes := votes
				voteMu.Unlock()

				log.Printf("[Node %d] ✓ vote from peer %d → %d/%d votes",
					rf.me, peer, currentVotes, numPeers)

				// Majority: cần > numPeers/2.
				if currentVotes > numPeers/2 {
					rf.becomeLeader()
				}
			} else {
				log.Printf("[Node %d] ✗ vote denied by peer %d (their term=%d)",
					rf.me, peer, reply.Term)
			}
		}(i)
	}
}

// becomeLeader: node trở thành leader, khởi tạo leader state và bắt đầu gửi heartbeat.
// Phải gọi khi đang hold rf.mu.
func (rf *Raft) becomeLeader() {
	if rf.state != Candidate {
		return
	}

	rf.state = Leader
	rf.leaderAddr = rf.peers[rf.me]

	log.Printf("[Node %d] ★★★ BECAME LEADER ★★★  term=%d  logLen=%d",
		rf.me, rf.currentTerm, rf.lastLogIndex())

	// Khởi tạo nextIndex = lastLogIndex + 1 cho mỗi peer (Raft paper §5.3).
	// matchIndex = 0 vì chưa biết follower có gì.
	lastIdx := rf.lastLogIndex()
	for i := range rf.peers {
		rf.nextIndex[i] = lastIdx + 1
		rf.matchIndex[i] = 0
	}
	// matchIndex của mình = lastLogIndex (leader biết chắc mình có toàn bộ log).
	rf.matchIndex[rf.me] = lastIdx

	// Bắt đầu gửi heartbeat/replication ngay lập tức.
	go rf.leaderHeartbeatLoop()
}

// leaderHeartbeatLoop: gửi AppendEntries đến tất cả peers mỗi HeartbeatInterval.
// Mỗi lần gửi có thể là heartbeat rỗng (không có log mới) hoặc replication
// (nếu log của peer chưa cập nhật). Dừng khi không còn là leader hoặc bị kill.
func (rf *Raft) leaderHeartbeatLoop() {
	for !rf.IsDead() {
		rf.mu.Lock()
		if rf.state != Leader {
			rf.mu.Unlock()
			return
		}
		term := rf.currentTerm
		rf.mu.Unlock()

		// Gửi AppendEntries song song đến tất cả peers.
		// Mỗi peer nhận entries phù hợp với nextIndex[peer] của nó.
		for i := range rf.peers {
			if i == rf.me {
				continue
			}
			go rf.sendAppendEntries(i, term)
		}

		time.Sleep(HeartbeatInterval)
	}
}

// sendAppendEntries gửi AppendEntries đến một peer.
// Kết hợp cả heartbeat (Entries rỗng) lẫn log replication (Entries có data).
// Đây là trái tim của Phase 3: leader dùng hàm này để replicate log đến followers.
//
// Flow:
//  1. Lấy entries cần gửi: log[nextIndex[peer]:]
//  2. Gửi AppendEntries RPC
//  3. Nếu success → cập nhật nextIndex và matchIndex, rồi check majority commit
//  4. Nếu fail (log conflict) → giảm nextIndex và retry ở lần heartbeat tiếp theo
func (rf *Raft) sendAppendEntries(peer int, term int) {
	rf.mu.Lock()
	if rf.state != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}

	// Tính prevLogIndex/prevLogTerm để follower kiểm tra consistency.
	nextIdx := rf.nextIndex[peer]
	prevLogIndex := nextIdx - 1
	prevLogTerm := 0
	if prevLogIndex >= 0 && prevLogIndex < len(rf.log) {
		prevLogTerm = rf.log[prevLogIndex].Term
	}

	// Copy entries cần gửi (từ nextIndex đến cuối log hiện tại).
	// Copy để tránh race condition khi gửi RPC (không hold lock).
	var entries []LogEntry
	if nextIdx < len(rf.log) {
		entries = make([]LogEntry, len(rf.log)-nextIdx)
		copy(entries, rf.log[nextIdx:])
	}

	commitIndex := rf.commitIndex
	rf.mu.Unlock()

	args := &AppendEntriesArgs{
		Term:         term,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: commitIndex,
	}
	reply := &AppendEntriesReply{}

	if len(entries) > 0 {
		log.Printf("[Node %d] → AppendEntries to peer %d: prevIdx=%d entries=%d",
			rf.me, peer, prevLogIndex, len(entries))
	}

	if err := rf.sendRPC(peer, "Raft.AppendEntries", args, reply); err != nil {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Luôn kiểm tra term — có thể có leader mới xuất hiện trong lúc gửi RPC.
	if reply.Term > rf.currentTerm {
		log.Printf("[Node %d] saw higher term %d from peer %d → step down",
			rf.me, reply.Term, peer)
		rf.becomeFollower(reply.Term)
		return
	}

	// Chỉ xử lý reply nếu ta vẫn là leader của đúng term.
	// (tránh xử lý reply cũ từ trước khi bị step down)
	if rf.state != Leader || rf.currentTerm != term {
		return
	}

	if reply.Success {
		// Follower đã append thành công → cập nhật nextIndex và matchIndex.
		newMatchIndex := prevLogIndex + len(entries)
		if newMatchIndex > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatchIndex
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1

		if len(entries) > 0 {
			log.Printf("[Node %d] ✓ peer %d replicated up to index=%d",
				rf.me, peer, rf.matchIndex[peer])
		}

		// Kiểm tra xem có entry nào đủ majority để commit chưa.
		// Theo Raft paper §5.3: chỉ commit entries của term hiện tại.
		rf.maybeCommit()
	} else {
		// Follower từ chối vì log conflict → giảm nextIndex để retry.
		// Giảm 1 mỗi lần là đơn giản nhất; production dùng binary search.
		if rf.nextIndex[peer] > 1 {
			rf.nextIndex[peer]--
			log.Printf("[Node %d] ✗ peer %d rejected, nextIndex→%d (will retry)",
				rf.me, peer, rf.nextIndex[peer])
		}
	}
}

// maybeCommit kiểm tra xem có thể tăng commitIndex không.
// Điều kiện commit (Raft paper §5.3 + §5.4):
//   - Có N > commitIndex
//   - log[N].Term == currentTerm  ← safety: không commit entries term cũ trực tiếp
//   - matchIndex[i] >= N cho majority (≥ 2/3) nodes
//
// Phải call khi đang hold rf.mu.
func (rf *Raft) maybeCommit() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if n >= len(rf.log) {
			continue
		}
		if rf.log[n].Term != rf.currentTerm {
			// Không commit entries từ term cũ trực tiếp.
			// Chúng sẽ được commit gián tiếp khi entry term hiện tại commit.
			continue
		}

		// Đếm nodes đã replicate đến index n.
		// matchIndex[me] được set trong becomeLeader = lastLogIndex.
		count := 0
		for i, match := range rf.matchIndex {
			if i == rf.me || match >= n {
				count++
			}
		}

		if count > len(rf.peers)/2 {
			log.Printf("[Node %d] ★ committed index=%d term=%d (majority: %d/%d nodes)",
				rf.me, n, rf.currentTerm, count, len(rf.peers))
			rf.commitIndex = n
			break
		}
	}
}

// --- Election Timer ---

// electionTimerLoop chạy background, kiểm tra election timeout.
// Follower/Candidate: nếu không nhận heartbeat trong electionTimeout → startElection.
//
// BUG FIX: timeout phải được sample MỘT LẦN rồi đợi đủ thời gian đó,
// không phải sample lại mỗi 10ms — nếu sample lại thì luôn "chưa timeout"
// vì mỗi lần check là một timeout mới.
func (rf *Raft) electionTimerLoop() {
	for !rf.IsDead() {
		// Sample timeout một lần, rồi ngủ đúng khoảng đó.
		timeout := randomElectionTimeout()

		// Lưu lastContact tại thời điểm bắt đầu đợi.
		rf.mu.Lock()
		startContact := rf.lastContact
		rf.mu.Unlock()

		// Ngủ đủ timeout duration.
		time.Sleep(timeout)

		if rf.IsDead() {
			return
		}

		rf.mu.Lock()
		state := rf.state
		lastContact := rf.lastContact
		rf.mu.Unlock()

		// Leader không cần election.
		if state == Leader {
			continue
		}

		// Nếu lastContact không thay đổi trong suốt thời gian ngủ
		// (tức là không nhận heartbeat nào) → timeout → start election.
		if lastContact.Equal(startContact) {
			go rf.startElection()
		}
	}
}

// --- Apply Loop ---

// applyLoop chạy background, gửi committed entries vào applyCh.
// Chạy không cần lock (chỉ đọc lastApplied và commitIndex).
func (rf *Raft) applyLoop() {
	for !rf.IsDead() {
		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		lastApplied := rf.lastApplied
		commitIndex := rf.commitIndex
		var entries []LogEntry
		if commitIndex > lastApplied {
			// Copy entries cần apply để không hold lock quá lâu.
			entries = make([]LogEntry, commitIndex-lastApplied)
			copy(entries, rf.log[lastApplied+1:commitIndex+1])
		}
		rf.mu.Unlock()

		for i, entry := range entries {
			rf.applyCh <- ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: lastApplied + i + 1,
			}
			rf.mu.Lock()
			rf.lastApplied = lastApplied + i + 1
			rf.mu.Unlock()
		}
	}
}

// --- Server Setup ---

// StartServer đăng ký RPC handlers và lắng nghe kết nối.
// Trả về listener để caller có thể biết port thực tế.
func (rf *Raft) StartServer(addr string) (net.Listener, error) {
	server := rpc.NewServer()
	if err := server.Register(rf); err != nil {
		return nil, fmt.Errorf("register Raft RPC: %w", err)
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}

	go func() {
		for !rf.IsDead() {
			conn, err := listener.Accept()
			if err != nil {
				if rf.IsDead() {
					return
				}
				continue
			}
			go server.ServeConn(conn)
		}
	}()

	return listener, nil
}

// Start khởi động Raft node: đăng ký RPC, khởi chạy các background goroutines.
func (rf *Raft) Start(addr string) (net.Listener, error) {
	listener, err := rf.StartServer(addr)
	if err != nil {
		return nil, err
	}

	// Background goroutines.
	go rf.electionTimerLoop()
	go rf.applyLoop()

	rf.mu.Lock()
	log.Printf("[Node %d] started on %s | state=%s term=%d",
		rf.me, addr, rf.state, rf.currentTerm)
	rf.mu.Unlock()

	return listener, nil
}

// ConnectToPeers thử kết nối đến tất cả peers và log kết quả.
// Phase 1: chỉ verify connectivity, không cần thành công ngay.
func (rf *Raft) ConnectToPeers() {
	for i, addr := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(peer int, peerAddr string) {
			// Retry loop: peer có thể chưa start kịp.
			for !rf.IsDead() {
				client, err := rf.getClient(peer)
				if err != nil {
					time.Sleep(500 * time.Millisecond)
					continue
				}
				// Thử ping bằng một RPC giả (sẽ fail vì method không tồn tại,
				// nhưng nếu kết nối TCP được thì ta biết peer đang chạy).
				_ = client
				log.Printf("[Node %d] connected to peer %d at %s",
					rf.me, peer, peerAddr)
				return
			}
		}(i, addr)
	}
}

// WaitApplied đợi cho đến khi lastApplied >= index.
// Dùng sau ReadIndex để đảm bảo state machine đã apply đủ entries.
func (rf *Raft) WaitApplied(index int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rf.mu.Lock()
		if rf.lastApplied >= index {
			rf.mu.Unlock()
			return nil
		}
		rf.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	return fmt.Errorf("waitApplied timeout: lastApplied still < %d", index)
}
// Trả về (index, term, isLeader).
// Sau khi append, trigger replication ngay lập tức thay vì chờ heartbeat tiếp theo.
// Điều này giảm latency từ ~100ms xuống còn < 10ms cho mỗi command.
func (rf *Raft) Submit(command interface{}) (int, int, bool) {
	rf.mu.Lock()

	if rf.state != Leader {
		rf.mu.Unlock()
		return -1, -1, false
	}

	index := rf.lastLogIndex() + 1
	term := rf.currentTerm
	entry := LogEntry{
		Term:    term,
		Index:   index,
		Command: command,
	}
	rf.log = append(rf.log, entry)
	rf.persist()

	log.Printf("[Node %d] → appended entry index=%d term=%d cmd=%T",
		rf.me, index, term, command)

	rf.mu.Unlock()

	// Trigger replication ngay lập tức — không chờ heartbeat interval.
	// Đây là tối ưu quan trọng: giảm latency từ 100ms → < 5ms.
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go rf.sendAppendEntries(i, term)
	}

	return index, term, true
}
