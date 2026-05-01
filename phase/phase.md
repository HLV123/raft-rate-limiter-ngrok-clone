# Distributed Rate Limiter — Roadmap 6 Phases

Mục tiêu: xây dựng từ đầu một distributed rate limiter 3 nodes dùng Raft consensus,
chạy native trên Windows, không dùng thư viện ngoài.

Tech stack: Go, net/rpc, encoding/gob, không framework.

---

## Phase 1 — Bootstrap Cluster

### Làm gì

Khởi động 3 Raft nodes, các nodes kết nối với nhau qua RPC, log rõ trạng thái.

Những gì được implement:
- Raft struct với đầy đủ state: persistent (currentTerm, votedFor, log[]),
  volatile (commitIndex, lastApplied, lastContact), leader-only (nextIndex[], matchIndex[])
- persist() / readPersist(): ghi và đọc state ra disk bằng encoding/gob
- RPC transport: lazy connect với auto-reconnect, dùng net/rpc thuần túy
- Raft RPC server: handler RequestVote và AppendEntries
- Rate Limit RPC server: API CheckAndConsume, GetQuota, SetPolicy, GetClusterStatus
- QuotaStore: in-memory state machine
- CLI dashboard: lệnh status hiển thị state từng node
- Port convention: Node i dùng Raft :700i, API :800i

### Chạy lệnh

Terminal 1:
```
go run main.go --id 0 --port :7000 --peers :7001,:7002
```

Terminal 2:
```
go run main.go --id 1 --port :7001 --peers :7000,:7002
```

Terminal 3:
```
go run main.go --id 2 --port :7002 --peers :7000,:7001
```

Terminal 4:
```
go run cli/dashboard.go status
```

### Kết quả

```
╔══════════════════════════════════════════════════════════════════════════╗
║              Distributed Rate Limiter — Cluster Status                   ║
║    2026-05-01 08:35:09.364                                               ║
╠══════╦═════════════╦═══════════╦══════════╦═══════════╦══════════════════╣
║ Node ║   State     ║   Term    ║  LogLen  ║ Applied   ║  Leader Addr     ║
╠══════╬═════════════╬═══════════╬══════════╬═══════════╬══════════════════╣
║  0   ║  LEADER *   ║  8        ║  0       ║  0        ║  localhost:7000  ║
║  1   ║  Follower   ║  8        ║  0       ║  0        ║  localhost:7000  ║
║  2   ║  Follower   ║  8        ║  0       ║  0        ║  localhost:7000  ║
╚══════╩═════════════╩═══════════╩══════════╩═══════════╩══════════════════╝

  Online: 3/3  |  Leader: OK  |  Quorum: OK (can tolerate 2 more failure)
```

### Kết luận

3 nodes khởi động thành công và tự kết nối với nhau. Cluster tự bầu leader mà không
cần cấu hình thêm. Term=8 cho thấy cluster đã trải qua vài lần election trước khi ổn
định — đúng hành vi của Raft khi các nodes start không đồng thời.

---

## Phase 2 — Leader Election

### Làm gì

Cluster tự bầu 1 leader, leader crash thì bầu lại trong dưới 2 giây.

Những gì được implement:
- Fix bug electionTimerLoop: sample timeout MỘT LẦN rồi sleep đúng khoảng đó.
  Bug cũ sample lại mỗi 10ms nên không bao giờ thực sự timeout.
- startElection: Candidate tăng term, gửi RequestVote song song đến tất cả peers
- becomeLeader: khởi tạo nextIndex[], matchIndex[], bắt đầu leaderHeartbeatLoop
- leaderHeartbeatLoop: gửi AppendEntries rỗng mỗi 100ms
- becomeFollower: khi thấy term cao hơn, reset votedFor=-1 và persist trước khi respond
- CLI watch-election: real-time monitor hiển thị election events

Timing:
- HeartbeatInterval  = 100ms
- ElectionTimeoutMin = 300ms
- ElectionTimeoutMax = 500ms (random để tránh split vote)

### Chạy lệnh

Terminal 1, 2, 3: start cluster như Phase 1.

Terminal 4 — mở election monitor:
```
go run cli/dashboard.go watch-election
```

Sau đó đóng terminal của leader (Ctrl+C).

### Kết quả

```
╔══════════════════════════════════════════════════════╗
║  Election Monitor  08:26:46.153   Elections: 2       ║
╠══════╦═════════════╦═════════╦═══════════════════════╣
║ Node ║ State       ║  Term   ║ Info                  ║
╠══════╬═════════════╬═════════╬═══════════════════════╣
║  0   ║ OFFLINE     ║  -      ║ unreachable           ║
║  1   ║ LEADER *    ║  8      ║ serving requests      ║
║  2   ║ Follower    ║  8      ║ following             ║
╠══════════════════════════════════════════════════════╣
║ Recent Events                                        ║
╠══════════════════════════════════════════════════════╣
║  08:26:12  Leader elected: Node 0 (term=7)           ║
║  08:26:31  Leader Node 0 OFFLINE — electing...       ║
║  08:26:31  Election! term 7 -> 8                     ║
║  08:26:31  Leader elected: Node 1 (term=8)           ║
╚══════════════════════════════════════════════════════╝
```

### Kết luận

Failover diễn ra trong cùng 1 giây (08:26:31), nhanh hơn yêu cầu 2 giây. Term tăng
đúng từ 7 lên 8, không có 2 leader cùng term. Cluster tiếp tục hoạt động với 2/3 nodes
sau khi leader bị kill.

---

## Phase 3 — Log Replication

### Làm gì

Command được submit vào Raft log, replicate đến majority, commit, apply vào QuotaStore.

Những gì được implement:
- sendAppendEntries: gửi log entries thực sự kèm PrevLogIndex, PrevLogTerm
- maybeCommit: sau mỗi successful reply, tìm N lớn nhất sao cho log[N].Term==currentTerm
  và matchIndex[i]>=N cho majority. Chỉ commit entries của currentTerm (Raft safety rule)
- AppendEntries handler: kiểm tra consistency, truncate khi conflict, append entries mới
- submitAndWait: leader append, trigger replication ngay lập tức (không chờ heartbeat),
  wait trên channel cho đến khi committed và applied
- gob.Register(Command{}): bắt buộc register kiểu concrete trước khi encode interface{}
- Trigger replication ngay sau Submit: giảm latency từ 100ms xuống dưới 5ms

### Chạy lệnh

Terminal 1, 2, 3: start cluster.

Terminal 4:
```
go run cli/dashboard.go set-policy --user alice --limit 20 --window 60

go run gateway/simulator.go --user alice --gateways 3 --requests 15 --delay 0 --limit 20
```

### Kết quả

```
[GW1] req=1  allowed remaining=19
[GW2] req=1  allowed remaining=18
[GW0] req=1  allowed remaining=17
...
[GW2] req=7  rejected remaining=0
[GW0] req=7  allowed remaining=0
[GW1] req=8  rejected remaining=0

=== Ket qua Simulation ===
Thoi gian     : 160ms
Tong requests : 45
Allowed       : 20
Rejected      : 25
Errors        : 0
==========================
Tat ca 45 requests deu duoc xu ly
```

### Kết luận

Quota chính xác tuyệt đối: allowed=20/20, không over-count, không under-count.
3 gateways tranh nhau slot cuối cùng, Raft đảm bảo chỉ đúng 1 người thắng.
LogLen đồng nhất trên cả 3 nodes. Đây là bằng chứng của linearizability:
mọi gateway thấy cùng một quota tại cùng một thời điểm.

---

## Phase 4 — Crash Recovery

### Làm gì

Node restart tự catch up log từ leader, QuotaStore được rebuild đúng, quota state
không bị mất qua crash.

Những gì được implement:
- QuotaStore Snapshot: ghi state ra disk mỗi 10 entries, khi restart load snapshot
  trước rồi chỉ replay log từ lastApplied+1 trở đi
- Idempotent Apply: kiểm tra logIndex <= lastApplied, không apply cùng entry 2 lần
- becomeLeader: set matchIndex[me]=lastLogIndex để maybeCommit tính đúng majority
- AppendEntries catch-up: follower restart có nextIndex=1, leader gửi toàn bộ log,
  follower append và commit, applyLoop apply lại toàn bộ để rebuild QuotaStore
- ForceSnapshot on shutdown: ghi snapshot khi nhận SIGINT
- Dashboard cột Applied: hiển thị LastApplied để quan sát quá trình catch-up

### Chạy lệnh

Terminal 1, 2, 3: start cluster.

Terminal 4:
```
go run cli/dashboard.go set-policy --user crash_test --limit 20 --window 300

1..15 | ForEach-Object { go run cli/dashboard.go consume --user crash_test --cost 1 }

go run cli/dashboard.go status
```

Đóng terminal Node 1 (Ctrl+C).

```
1..3 | ForEach-Object { go run cli/dashboard.go consume --user crash_test --cost 1 }

go run cli/dashboard.go status
```

Mở terminal mới restart Node 1:
```
go run main.go --id 1 --port :7001 --peers :7000,:7002
```

Đợi 5 giây:
```
go run cli/dashboard.go status
go run cli/dashboard.go get-quota --user crash_test
go run cli/dashboard.go consume --user crash_test --cost 1
```

### Kết quả

Status sau khi consume 18 lần và Node 1 offline:
```
║  0   ║  LEADER *   ║  9  ║  19  ║  19  ║  localhost:7000  ║
║  1   ║  OFFLINE    ║  -  ║  -   ║  -   ║  -               ║
║  2   ║  Follower   ║  9  ║  19  ║  19  ║  localhost:7000  ║
```

Sau khi Node 1 restart và catch up:
```
║  0   ║  Follower   ║  9  ║  22  ║  22  ║  localhost:7002  ║
║  1   ║  Follower   ║  9  ║  22  ║  22  ║  localhost:7002  ║
║  2   ║  LEADER *   ║  9  ║  22  ║  22  ║  localhost:7002  ║

Online: 3/3  |  Leader: OK  |  Quorum: OK
```

Quota sau crash:
```
user=crash_test  remaining=0  limit=20  reset_in=45.9s
allowed=false  remaining=0  (quota exhausted)
```

### Kết luận

Node restart đọc lại persistent log từ disk, nhận thêm entries còn thiếu từ leader.
QuotaStore được rebuild hoàn toàn bằng cách replay log. Quota state chính xác dù
nhiều nodes đã crash và restart. LogLen=Applied=22 đồng nhất trên cả 3 nodes.

---

## Phase 5 — Gateway Simulator + Dashboard

### Làm gì

Demo end-to-end với nhiều gateway concurrent, quota chính xác qua failover.

Những gì được implement:
- Gateway Simulator: cache lastLeader index, exponential backoff khi retry sau failover,
  progress ticker in throughput mỗi giây, flag --limit verify quota accuracy, hiển thị
  avg latency và req/s
- Dashboard watch: progress bar, throughput ước tính, sync status từng node, quorum health
- demo.ps1: script tự động 7 bước toàn bộ flow

### Chạy lệnh

Terminal 4 — chạy script demo tự động:
```
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\scripts\demo.ps1
```

Script tự mở 3 terminal nodes, set policy, chạy simulator, kill leader giữa chừng,
restart node, verify final state.

### Kết quả

Normal run (không failover):
```
Tong requests : 120  (3 gateways x 40 requests)
Allowed       : 50   (chinh xac bang limit)
Rejected      : 70
Errors        : 0
Duration      : 423ms
Throughput    : 284 req/s
Avg Latency   : 10ms
QUOTA ACCURATE: no over/under count
```

Failover run (kill leader trong khi simulator đang chạy):
```
[1.0s] allowed=50  rejected=22  errors=0   (leader bi kill tai day)
[2.0s] allowed=50  rejected=52  errors=0   (leader moi tiep tuc serve)

Allowed  : 50   (van chinh xac bang limit)
Rejected : 70
Errors   : 0
QUOTA ACCURATE through failover (no double-count)
```

Crash recovery và final state:
```
║  0   ║  Follower  ║  2  ║  242  ║  242  ║  localhost:7001  ║
║  1   ║  LEADER *  ║  2  ║  242  ║  242  ║  localhost:7001  ║
║  2   ║  Follower  ║  2  ║  242  ║  242  ║  localhost:7001  ║

user=demo_user  remaining=0  reset_in=292s
allowed=false   (state preserved across failover + restart)
```

### Kết luận

3 gateways gửi concurrent, leader bị kill giữa chừng, cluster elect leader mới,
simulator tự retry — quota vẫn đúng 50, không một request nào bị double-count hay mất.
Node restart catch up 242 entries trong 5 giây. State được preserve hoàn toàn.

---

## Phase 6 — Log Safety (Figure 8) + Linearizable Read

### Làm gì

Giải quyết 2 concepts còn thiếu từ Phase 1-5:
- Concept 3: tại sao không được commit entry từ term cũ dù có majority
- Concept 5: sự khác biệt giữa eventual consistent read và linearizable read

Những gì được implement:
- figure8/main.go: mô phỏng Figure 8 trong Raft paper với 5 nodes, 4 steps,
  cho thấy SAFETY VIOLATION vs SAFETY GUARANTEED, chạy độc lập không cần cluster
- ReadIndex protocol (Raft paper Section 6.4): leader gửi heartbeat đến majority
  để xác nhận leadership trước khi đọc state machine
- WaitApplied: đợi lastApplied >= readIndex trước khi trả kết quả
- GetQuota flag --linearizable: 2 mode rõ ràng, eventual hoặc linearizable

### Chạy lệnh

Terminal 4 — chạy script tự động toàn bộ Phase 6:
```
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\scripts\verify-phase6.ps1
```

Script tự chạy Figure 8 (không cần cluster), sau đó tự start cluster,
set policy, consume, so sánh 2 mode đọc, đo latency, verify final state.

Hoặc chạy riêng Figure 8 (không cần cluster):
```
go run figure8/main.go
```

Hoặc so sánh 2 mode đọc thủ công sau khi start cluster:
```
go run cli/dashboard.go get-quota --user alice
go run cli/dashboard.go get-quota --user alice --linearizable
```

### Kết quả

Figure 8 — Step 4a (con đường nguy hiểm):
```
GIA SU: S1 commit entry(2,2) vi da co 3/5 majority
commitIndex = 2

SAU KHI S5 overwrite S2,S3:
S2   5   (1,1) (2,3)   YES
S3   5   (1,1) (2,3)   YES
S5   5   (1,1) (2,3)   LEADER

SAFETY VIOLATION!
entry(2,2) da duoc commit (commitIndex=2)
nhung bi overwrite boi entry(2,3) cua S5!
Du lieu da commit bi MAT
```

Figure 8 — Step 4b (con đường an toàn):
```
S1 commit entry(3,4) — entry cua currentTerm=4
entry(2,2) duoc commit GIAN TIEP

commitIndex=3: ca entry(2,2) lan entry(3,4) deu an toan

S5 KHONG the duoc bau vi:
S5's lastLogIndex=2, lastLogTerm=3
S3's lastLogIndex=3, lastLogTerm=4  (log dai hon, term cao hon)
S5 khong duoc S2,S3 vote -> S5 khong bao gio thanh leader
entry(2,2) KHONG BAO GIO bi overwrite

SAFETY GUARANTEED!
```

Linearizable Read — so sánh 2 mode từ follower:
```
Eventual     : remaining=10  limit=20  reset_in=295.6s  [eventual]
Linearizable : remaining=10  limit=20  reset_in=295.1s  [linearizable]
Ca 2 mode dong thuan: remaining=10
```

Latency đo được:
```
Avg eventual    : 378ms  (doc local store)
Avg linearizable: 388ms  (phai doi majority ack heartbeat)
```

Final state:
```
Eventual     : remaining=0  [eventual]
Linearizable : remaining=0  [linearizable]
Ca 2 mode thay remaining=0

Consume them: allowed=false  remaining=0  (quota exhausted)
```

Script results:
```
Phase 6 Results: PASS=8  FAIL=0

Concept 3 PASS: Figure 8 safety -- commit chi currentTerm
Concept 5 PASS: Linearizable read -- ReadIndex protocol
Tat ca 5 concepts hieu sau!
```

### Kết luận

Figure 8 chứng minh bằng simulation rằng nếu commit entry từ term cũ, leader mới
có thể overwrite nó và gây data loss. Rule trong maybeCommit() là bắt buộc:
chỉ commit entries của currentTerm, entries term cũ được commit gián tiếp.

Linearizable read khác eventual read ở chỗ: leader phải xác nhận mình vẫn là
leader (không bị partition) bằng cách nhận majority heartbeat ack trước khi đọc.
Cluster healthy thì 2 mode cho cùng kết quả, nhưng khi bị partition thì
eventual có thể trả data stale còn linearizable sẽ timeout và báo lỗi.

---

## Kết luận chung

### 5 concepts đã hiểu sâu

**1. Consensus algorithm** — Raft đảm bảo mọi decrement quota đi qua một pipeline
duy nhất (leader's log) trước khi có hiệu lực. Phase 3 chứng minh: 3 gateways
concurrent, allowed=20/20, không ai bypass được.

**2. Replicated state machine** — QuotaStore là hàm thuần túy nhận log entries theo
thứ tự và cho ra state. State không được truyền trực tiếp giữa nodes, chỉ log được
replicate. Phase 4 chứng minh: node restart với QuotaStore rỗng, replay log, ra đúng
remaining=0.

**3. Log replication với safety** — Chỉ commit entries của currentTerm. Entries term
cũ được commit gián tiếp. Phase 6 Figure 8 chứng minh: nếu vi phạm rule này, data
đã commit có thể bị overwrite và mất.

**4. Failure handling** — 2/3 majority đủ để cluster tiếp tục serve. 1/3 node crash
thì cluster vẫn count đúng. Node restart tự catch up log. Phase 4+5 chứng minh qua
nhiều scenario crash và restart khác nhau.

**5. Linearizability** — Write linearizability được đảm bảo bởi Raft log. Read
linearizability đòi hỏi thêm ReadIndex protocol: xác nhận leadership với majority
trước khi đọc. Eventual read nhanh hơn nhưng có thể stale khi network partition.
Phase 6 implement và verify cả 2 mode.

### Số liệu cuối cùng

```
Throughput        : 284 req/s (3 gateways concurrent)
Avg latency       : 10ms per request
Failover time     : < 1 giay (yeu cau: < 2 giay)
Catch-up speed    : 242 entries trong 5 giay
Quota accuracy    : allowed=50/50 qua failover, 0 double-count, 0 errors
Crash scenarios   : kill 1 node, kill 2 nodes, kill leader mid-simulation -- tat ca pass
```
