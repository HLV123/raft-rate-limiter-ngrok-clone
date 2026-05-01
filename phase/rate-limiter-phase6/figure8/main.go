package main

// figure8.go — Mô phỏng Figure 8 trong Raft paper (Ongaro & Ousterhout 2014)
//
// Đây là corner case nguy hiểm nhất của Raft:
// "Tại sao leader KHÔNG được commit entries từ term cũ dù đã có majority?"
//
// Scenario (5 nodes: S1..S5):
//   Step 1: S1 là leader term=2, replicate entry(index=2,term=2) đến S2
//   Step 2: S1 crash. S5 được bầu làm leader term=3,
//           replicate entry(index=2,term=3) đến chính nó (chưa đến ai khác)
//   Step 3: S5 crash. S1 được bầu lại term=4,
//           replicate entry(index=2,term=2) đến S2,S3 → có 3/5 majority
//           NẾU S1 commit entry(index=2,term=2) tại đây → NGUY HIỂM!
//   Step 4a (unsafe path): S1 crash trước khi commit entry term=4.
//           S5 được bầu (term=5), overwrite entry(index=2) bằng term=3
//           → entry(index=2,term=2) đã được "commit" bị mất! SAFETY VIOLATION!
//   Step 4b (safe path): S1 commit entry(index=3,term=4) trước.
//           maybeCommit chỉ commit entries của currentTerm (term=4).
//           Entry(index=2,term=2) được commit GIÁN TIẾP cùng lúc.
//           Giờ S5 không thể được bầu vì log của nó lỗi thời hơn S2,S3.
//
// Chạy: go run raft/figure8.go

import (
	"fmt"
	"strings"
)

// Entry đại diện một Raft log entry.
type Entry struct {
	Index int
	Term  int
}

func (e Entry) String() string {
	if e.Index == 0 {
		return "   "
	}
	return fmt.Sprintf("(%d,%d)", e.Index, e.Term)
}

// NodeState đại diện state của một Raft node trong simulation.
type NodeState struct {
	ID          int
	Log         []Entry // index 0 = dummy entry
	CurrentTerm int
	IsLeader    bool
	IsAlive     bool
	VotedFor    int
}

func newNode(id int) NodeState {
	return NodeState{
		ID:       id,
		Log:      []Entry{{0, 0}}, // dummy entry
		IsAlive:  true,
		VotedFor: -1,
	}
}

func (n NodeState) lastLogIndex() int { return len(n.Log) - 1 }
func (n NodeState) lastLogTerm() int  { return n.Log[len(n.Log)-1].Term }

// Simulation là trạng thái toàn bộ cluster.
type Simulation struct {
	Nodes       [5]NodeState
	CommitIndex int // global committed index (đơn giản hóa)
	Step        int
}

func newSimulation() *Simulation {
	s := &Simulation{}
	for i := 0; i < 5; i++ {
		s.Nodes[i] = newNode(i + 1) // S1..S5
	}
	return s
}

// printState in trạng thái hiện tại của cluster.
func (s *Simulation) printState(title string, highlight string) {
	fmt.Printf("\n  %s\n", title)
	fmt.Println("  " + strings.Repeat("─", 62))
	fmt.Printf("  %-4s %-8s %-8s %-30s %s\n",
		"Node", "Term", "Leader", "Log [ (index,term) ]", "Alive")
	fmt.Println("  " + strings.Repeat("─", 62))

	for _, n := range s.Nodes {
		alive := "YES"
		if !n.IsAlive {
			alive = "CRASH"
		}
		leader := ""
		if n.IsLeader && n.IsAlive {
			leader = "LEADER"
		}

		// Build log string
		logStr := ""
		for i, e := range n.Log {
			if i == 0 {
				continue
			}
			logStr += e.String() + " "
		}
		if logStr == "" {
			logStr = "(empty)"
		}

		fmt.Printf("  S%-3d %-8d %-8s %-30s %s\n",
			n.ID, n.CurrentTerm, leader, logStr, alive)
	}

	if s.CommitIndex > 0 {
		fmt.Printf("\n  commitIndex = %d\n", s.CommitIndex)
	}

	if highlight != "" {
		fmt.Printf("\n  >> %s\n", highlight)
	}
	fmt.Println()
}

func (s *Simulation) appendEntry(nodeIdx int, entry Entry) {
	s.Nodes[nodeIdx].Log = append(s.Nodes[nodeIdx].Log, entry)
}

func (s *Simulation) setLeader(nodeIdx int, term int) {
	for i := range s.Nodes {
		s.Nodes[i].IsLeader = false
	}
	s.Nodes[nodeIdx].IsLeader = true
	s.Nodes[nodeIdx].CurrentTerm = term
	s.Nodes[nodeIdx].IsAlive = true
}

func (s *Simulation) crash(nodeIdx int) {
	s.Nodes[nodeIdx].IsAlive = false
	s.Nodes[nodeIdx].IsLeader = false
}

func (s *Simulation) replicateTo(fromIdx, toIdx int) {
	from := s.Nodes[fromIdx]
	// Copy toàn bộ log từ leader sang follower (simplified)
	newLog := make([]Entry, len(from.Log))
	copy(newLog, from.Log)
	s.Nodes[toIdx].Log = newLog
	s.Nodes[toIdx].CurrentTerm = from.CurrentTerm
}

func main() {
	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════════════╗")
	fmt.Println("║   Figure 8 — Raft Paper: Tại sao KHÔNG commit term cũ       ║")
	fmt.Println("║   Nguồn: Ongaro & Ousterhout 2014, Section 5.4.2            ║")
	fmt.Println("╚══════════════════════════════════════════════════════════════╝")

	sim := newSimulation()

	// ─────────────────────────────────────────────────────────────
	fmt.Println("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  STEP 1: S1 là leader term=2, append entry(2,2) vào log")
	fmt.Println("          Replicate đến S2 nhưng CHƯA đến S3,S4,S5")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	// S1 là leader term=2, có entry index=1,term=1 (từ trước)
	sim.setLeader(0, 2) // S1
	for i := 0; i < 5; i++ {
		sim.appendEntry(i, Entry{1, 1}) // entry cũ từ term 1
	}
	// S1 append entry mới index=2,term=2
	sim.appendEntry(0, Entry{2, 2}) // chỉ S1 có
	sim.replicateTo(0, 1)           // replicate sang S2

	sim.printState("Trạng thái sau Step 1:",
		"S1 và S2 có entry(2,2). S3,S4,S5 chưa có.")

	// ─────────────────────────────────────────────────────────────
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  STEP 2: S1 CRASH. S5 được bầu làm leader term=3")
	fmt.Println("          S5 append entry(2,3) vào log của chính nó")
	fmt.Println("          (S5 có thể được bầu vì S3,S4,S5 không có entry(2,2))")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	sim.crash(0) // S1 crash
	sim.setLeader(4, 3) // S5 leader term=3
	sim.Nodes[4].Log = []Entry{{0, 0}, {1, 1}} // S5 chỉ có log cũ
	sim.appendEntry(4, Entry{2, 3})             // S5 append entry của chính nó

	sim.printState("Trạng thái sau Step 2:",
		"S5 có entry(2,3). S2 vẫn có entry(2,2). CONFLICT tại index=2!")

	// ─────────────────────────────────────────────────────────────
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  STEP 3: S5 CRASH. S1 restart, được bầu lại term=4")
	fmt.Println("          S1 replicate entry(2,2) đến S2,S3 → có 3/5 majority!")
	fmt.Println("          CÂU HỎI: S1 có nên commit entry(2,2) ngay bây giờ không?")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	sim.crash(4) // S5 crash
	// S1 restart và được bầu term=4
	sim.Nodes[0].IsAlive = true
	sim.setLeader(0, 4)
	sim.Nodes[0].CurrentTerm = 4
	// S1 replicate entry(2,2) đến S3
	sim.replicateTo(0, 2) // S3 giờ có entry(2,2)
	sim.Nodes[2].CurrentTerm = 4

	sim.printState("Trạng thái sau Step 3:",
		"S1,S2,S3 đều có entry(2,2) → 3/5 majority! Nhưng S1 CHƯA commit.")

	// ─────────────────────────────────────────────────────────────
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  STEP 4a — CON ĐƯỜNG NGUY HIỂM (nếu commit entry term cũ)")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println()
	fmt.Println("  GIẢ SỬ: S1 commit entry(2,2) vì đã có 3/5 majority")
	fmt.Println("  commitIndex = 2  ← coi như đã committed")
	fmt.Println()
	fmt.Println("  Tiếp theo: S1 CRASH lần nữa (trước khi replicate đến S4,S5)")
	fmt.Println()

	// Clone simulation để chạy scenario unsafe
	simUnsafe := *sim
	simUnsafe.CommitIndex = 2 // GIẢ SỬ đã commit entry(2,2)

	// S1 crash
	simUnsafe.crash(0)

	// S5 restart (vẫn có entry(2,3)) và được bầu làm leader term=5
	// S5 có thể được bầu vì S4 không có entry(2,x) → S5's log không lỗi thời hơn S4
	simUnsafe.Nodes[4].IsAlive = true
	simUnsafe.setLeader(4, 5)

	simUnsafe.printState("S5 được bầu làm leader term=5:",
		"S5 có entry(2,3). S5 overwrite S2,S3 bằng entry(2,3)!")

	// S5 overwrite S2 và S3
	simUnsafe.replicateTo(4, 1) // S2 bị overwrite
	simUnsafe.replicateTo(4, 2) // S3 bị overwrite
	simUnsafe.Nodes[1].CurrentTerm = 5
	simUnsafe.Nodes[2].CurrentTerm = 5

	simUnsafe.printState("SAU KHI S5 overwrite S2,S3:",
		"")

	fmt.Println("  ╔══════════════════════════════════════════════════════════╗")
	fmt.Println("  ║  SAFETY VIOLATION!                                       ║")
	fmt.Println("  ║  entry(2,2) đã được commit (commitIndex=2)               ║")
	fmt.Println("  ║  nhưng bị overwrite bởi entry(2,3) của S5!               ║")
	fmt.Println("  ║  → Dữ liệu đã commit bị MẤT → hệ thống không an toàn    ║")
	fmt.Println("  ╚══════════════════════════════════════════════════════════╝")
	fmt.Println()

	// ─────────────────────────────────────────────────────────────
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  STEP 4b — CON ĐƯỜNG AN TOÀN (Raft paper §5.4.2)")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println()
	fmt.Println("  QUY TẮC: S1 KHÔNG commit entry(2,2) dù có 3/5 majority")
	fmt.Println("  Lý do: entry(2,2) thuộc term=2, không phải currentTerm=4")
	fmt.Println()
	fmt.Println("  Thay vào đó: S1 append entry(3,4) — entry của currentTerm=4")
	fmt.Println("  Replicate entry(3,4) đến S3 → majority cho entry(3,4)")
	fmt.Println("  commit entry(3,4) → entry(2,2) được commit GIÁN TIẾP")
	fmt.Println()

	// Clone simulation để chạy scenario safe
	simSafe := *sim
	// S1 append entry mới của currentTerm=4
	simSafe.appendEntry(0, Entry{3, 4})
	simSafe.replicateTo(0, 2) // replicate đến S3
	simSafe.Nodes[2].CurrentTerm = 4

	simSafe.CommitIndex = 3 // commit entry(3,4) → cả entry(2,2) cũng committed

	simSafe.printState("S1 commit entry(3,4) — entry(2,2) committed gián tiếp:",
		"commitIndex=3: cả entry(2,2) lẫn entry(3,4) đều an toàn")

	fmt.Println("  Bây giờ S5 KHÔNG thể được bầu làm leader vì:")
	fmt.Println("  S5's lastLogIndex=2, lastLogTerm=3")
	fmt.Println("  S2's lastLogIndex=3, lastLogTerm=4  ← log dài hơn và term cao hơn")
	fmt.Println("  S3's lastLogIndex=3, lastLogTerm=4")
	fmt.Println("  → S5 không được S2,S3 vote → S5 không bao giờ thành leader")
	fmt.Println("  → entry(2,2) KHÔNG BAO GIỜ bị overwrite")
	fmt.Println()
	fmt.Println("  ╔══════════════════════════════════════════════════════════╗")
	fmt.Println("  ║  SAFETY GUARANTEED!                                      ║")
	fmt.Println("  ║  Rule: chỉ commit entries của currentTerm                ║")
	fmt.Println("  ║  Entries term cũ được commit GIÁN TIẾP khi có entry      ║")
	fmt.Println("  ║  của currentTerm commit sau nó.                          ║")
	fmt.Println("  ╚══════════════════════════════════════════════════════════╝")

	// ─────────────────────────────────────────────────────────────
	fmt.Println()
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  KẾT LUẬN: Rule trong maybeCommit()")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println()
	fmt.Println("  // Code trong raft.go:")
	fmt.Println("  if rf.log[n].Term != rf.currentTerm {")
	fmt.Println("      continue  // BỎ QUA — không commit entries term cũ")
	fmt.Println("  }")
	fmt.Println()
	fmt.Println("  Tại sao an toàn: nếu entry term cũ có thể bị overwrite")
	fmt.Println("  (step 4a), thì leader mới SẼ overwrite nó → data loss.")
	fmt.Println()
	fmt.Println("  Tại sao entries term cũ vẫn được commit:")
	fmt.Println("  Khi leader commit entry của currentTerm, tất cả entries")
	fmt.Println("  trước nó trong log cũng được commit theo — commitIndex tăng")
	fmt.Println("  qua tất cả entries cũ hơn.")
	fmt.Println()
	fmt.Println("  Đây là lý do code dùng maybeCommit() thay vì")
	fmt.Println("  commit từng entry riêng lẻ.")
	fmt.Println()
}
