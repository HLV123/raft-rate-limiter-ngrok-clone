# Architecture & Structure

---

## Kiến trúc hệ thống

### Distributed Rate Limiter (6 Phases)

```
┌─────────────────────────────────────────────────────────────────────┐
│                        GATEWAY LAYER                                │
│                                                                     │
│   Gateway 0          Gateway 1          Gateway 2                   │
│  (simulator)        (simulator)        (simulator)                  │
│      │                   │                   │                      │
│      └───────────────────┼───────────────────┘                      │
│                          │ CheckAndConsume(userId, cost)            │
└──────────────────────────┼──────────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     RATE LIMIT SERVER LAYER                         │
│                    (port 8000 / 8001 / 8002)                        │
│                                                                     │
│   ┌──────────────────────────────────────────────────────────────┐  │
│   │  RateLimitServer                                             │  │
│   │                                                              │  │
│   │  CheckAndConsume ──► isLeader? ──No──► forwardToLeader()     │  │
│   │                          │                                   │  │
│   │                         Yes                                  │  │
│   │                          │                                   │  │
│   │                          ▼                                   │  │
│   │                   submitAndWait(cmd)                         │  │
│   │                          │                                   │  │
│   │  GetQuota ──► Linearizable? ──Yes──► ReadIndex()             │  │
│   │                          │              │                    │  │
│   │                         No              ▼                    │  │
│   │                          │       heartbeat majority          │  │
│   │                          ▼       waitApplied(idx)            │  │
│   │                   QuotaStore.GetQuota()                      │  │
│   └──────────────────────────────────────────────────────────────┘  │
│                          │                                          │
│                    applyCh channel                                  │
│                          │                                          │
│   ┌──────────────────────▼───────────────────────────────────────┐  │
│   │  QuotaStore (State Machine)                                  │  │
│   │                                                              │  │
│   │  Apply(cmd, logIndex)                                        │  │
│   │    CONSUME    → consume(userId, cost, timestamp)             │  │
│   │    SET_POLICY → setPolicy(userId, limit, windowSeconds)      │  │
│   │                                                              │  │
│   │  policies: map[userId → Policy{Limit, WindowSeconds}]        │  │
│   │  buckets:  map[userId → Bucket{Remaining, ResetAt}]          │  │
│   │                                                              │  │
│   │  saveSnapshot() every 10 entries → node-X.snapshot           │  │
│   └──────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
                           │
                           │ Submit(cmd) / ReadIndex()
                           ▼
┌─────────────────────────────────────────────────────────────────────┐
│                        RAFT LAYER                                   │
│              (port 7000 / 7001 / 7002)                              │
│                                                                     │
│   Node 0 (Leader)          Node 1 (Follower)    Node 2 (Follower)   │
│  ┌─────────────────┐       ┌──────────────┐     ┌──────────────┐    │
│  │ state: Leader   │       │ state:       │     │ state:       │    │
│  │ currentTerm: N  │◄─────►│ Follower     │◄───►│ Follower     │    │
│  │ log[]: entries  │       │ currentTerm  │     │ currentTerm  │    │
│  │ commitIndex: K  │       │ log[]        │     │ log[]        │    │
│  └────────┬────────┘       └──────────────┘     └──────────────┘    │
│           │                                                         │
│   ┌───────▼──────────────────────────────────────────────────────┐  │
│   │  Raft Core                                                   │  │
│   │                                                              │  │
│   │  Submit(cmd)                                                 │  │
│   │    → append to log[]                                         │  │
│   │    → persist (currentTerm + votedFor + log[]) to disk        │  │
│   │    → sendAppendEntries to all peers (goroutines)             │  │
│   │                                                              │  │
│   │  sendAppendEntries(peer)                                     │  │
│   │    → send PrevLogIndex, PrevLogTerm, Entries[]               │  │
│   │    → on Success: matchIndex[peer]++ → maybeCommit()          │  │
│   │    → on Fail:    nextIndex[peer]-- (retry with older entries)│  │
│   │                                                              │  │
│   │  maybeCommit()                                               │  │
│   │    → find N: log[N].Term == currentTerm                      │  │
│   │           AND matchIndex[i] >= N for majority                │  │
│   │    → commitIndex = N                                         │  │
│   │    → applyLoop sends entries to applyCh                      │  │
│   │                                                              │  │
│   │  RequestVote(args)                                           │  │
│   │    → grant if: term >= currentTerm                           │  │
│   │              AND log is at least as up-to-date               │  │
│   │              AND not voted yet this term                     │  │
│   │                                                              │  │
│   │  electionTimerLoop()                                         │  │
│   │    → sleep random 300-500ms                                  │  │
│   │    → if lastContact unchanged → startElection()              │  │
│   │                                                              │  │
│   │  ReadIndex() [Phase 6 — linearizable read]                   │  │
│   │    → record readIndex = commitIndex                          │  │
│   │    → send heartbeat to majority, wait ack                    │  │
│   │    → waitApplied(readIndex)                                  │  │
│   │    → safe to read QuotaStore                                 │  │
│   └──────────────────────────────────────────────────────────────┘  │
│                          │                                          │
│                   Persist to disk                                   │
│           node-X.state (term, votedFor, log[])                      │
│           node-X.snapshot (QuotaStore state)                        │
└─────────────────────────────────────────────────────────────────────┘

Figure 8 Visualizer (Phase 6 — standalone, no cluster needed)
┌─────────────────────────────────────────────────────────────────────┐
│  go run figure8/main.go                                             │
│                                                                     │
│  Simulates 5-node cluster across 4 steps:                           │
│  Step 1: S1 leader term=2, replicates entry(2,2) to S2 only         │
│  Step 2: S1 crash → S5 elected term=3, appends entry(2,3)           │
│  Step 3: S5 crash → S1 re-elected term=4, replicates entry(2,2)     │
│          to S2,S3 → 3/5 majority. Should S1 commit entry(2,2)?      │
│  Step 4a UNSAFE: commit entry(term=2) → S5 can overwrite → LOST     │
│  Step 4b SAFE:   commit entry(term=4) → entry(2,2) committed        │
│                  indirectly → S5 can never be elected again         │
└─────────────────────────────────────────────────────────────────────┘
```

---

### ngrok-clone

```
┌─────────────────────────────────────────────────────────────────────┐
│                      EXTERNAL DEVICES (same WiFi)                   │
│                                                                     │
│   Phone / Laptop / Tablet                                           │
│   opens http://192.168.27.101:7003                                  │
└──────────────────────────────┬──────────────────────────────────────┘
                               │ HTTP request
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    ngrok-clone SERVER                               │
│               listens 0.0.0.0 (all interfaces)                      │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Dashboard + API  (port 4040)                                │   │
│  │                                                              │   │
│  │  GET  /                  → serve static/index.html           │   │
│  │  GET  /api/tunnels       → list all tunnels (JSON)           │   │
│  │  POST /api/tunnels       → create tunnel, alloc port         │   │
│  │  DEL  /api/tunnels/{id}  → delete tunnel, close listener     │   │
│  │  GET  /api/tunnels/{id}/requests → request logs (JSON)       │   │
│  │  GET  /api/events        → SSE stream (real-time events)     │   │
│  │  GET  /api/stats         → cluster stats (JSON)              │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Tunnel Manager                                              │   │
│  │                                                              │   │
│  │  createTunnel(localAddr, proto)                              │   │
│  │    → allocPort(): find free port starting from 7001          │   │
│  │    → net.Listen("0.0.0.0:700X")                              │   │
│  │    → publicURL = "http://192.168.27.101:700X"                │   │
│  │    → go serveTunnel(tunnel, listener)                        │   │
│  │    → broadcastEvent("tunnel_created") via SSE                │   │
│  │                                                              │   │
│  │  deleteTunnel(id)                                            │   │
│  │    → listener.Close() → port released                        │   │
│  │    → broadcastEvent("tunnel_deleted") via SSE                │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  Tunnel Proxy (one per tunnel, own port)                     │   │
│  │                                                              │   │
│  │  serveTunnel(tunnel, listener)                               │   │
│  │    → http.Server on port 700X                                │   │
│  │    → every request:                                          │   │
│  │        count bytes in/out                                    │   │
│  │        httputil.ReverseProxy → forward to localAddr          │   │
│  │        log RequestLog{method,path,status,duration,headers}   │   │
│  │        tunnel.Requests++                                     │   │
│  │        broadcastEvent("request") via SSE                     │   │
│  │                                                              │   │
│  │  ErrorHandler (502):                                         │   │
│  │    → render styled error page if local service is down       │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │  SSE Broadcast                                               │   │
│  │                                                              │   │
│  │  sseClients: []chan string                                   │   │
│  │                                                              │   │
│  │  events pushed to ALL connected dashboard browsers:          │   │
│  │    "init"           → full tunnel list on connect            │   │
│  │    "tunnel_created" → new tunnel data                        │   │
│  │    "tunnel_deleted" → deleted tunnel data                    │   │
│  │    "request"        → RequestLog of each proxied request     │   │
│  └──────────────────────────────────────────────────────────────┘   │
│                                                                     │
│  getOutboundIP()                                                    │
│    → dial UDP 8.8.8.8:80 (no packets sent)                          │
│    → read local address → LAN IP of this machine                    │
└─────────────────────────────────────────────────────────────────────┘
                               │ reverse proxy
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    LOCAL SERVICE (same machine)                     │
│                                                                     │
│   localhost:62157   ← testserver.go  (demo web app, 3 buttons)      │
│   localhost:8888    ← echo server    (auto-started, JSON echo)      │
│   localhost:3000    ← any local dev server (React, Next.js, etc.)   │
└─────────────────────────────────────────────────────────────────────┘

Dashboard UI (static/index.html) — runs in browser, connects via SSE
┌─────────────────────────────────────────────────────────────────────┐
│  EventSource('/api/events')                                         │
│    ← receives: init, tunnel_created, tunnel_deleted, request        │
│    → updates: sidebar tunnel list, request inspector, stats         │
│                                                                     │
│  fetch('/api/tunnels', POST)  → create tunnel                       │
│  fetch('/api/tunnels/id', DELETE) → delete tunnel                   │
│  fetch('/api/tunnels/id/requests') → load request history           │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Cấu trúc thư mục

### Phase 6 — Distributed Rate Limiter

```
rate-limiter-phase6/
├── main.go                        ← Entry point: parse flags, wire Raft + RateLimit
├── go.mod
├── raft/
│   ├── raft.go                    ← Core Raft: election, heartbeat, log replication,
│   │                                 persist/readPersist, ReadIndex, WaitApplied
│   ├── log.go                     ← LogEntry struct {Term, Index, Command}
│   └── rpc.go                     ← RequestVoteArgs/Reply, AppendEntriesArgs/Reply
├── ratelimit/
│   ├── server.go                  ← RateLimitServer: CheckAndConsume, GetQuota,
│   │                                 SetPolicy, GetClusterStatus, submitAndWait,
│   │                                 StartApplyLoop, forwardToLeader
│   ├── store.go                   ← QuotaStore state machine: Apply, consume,
│   │                                 setPolicy, saveSnapshot, loadSnapshot
│   └── rpc.go                     ← RPC types: Command, Result, CheckAndConsumeArgs,
│                                     GetQuotaArgs (Linearizable flag), SetPolicyArgs,
│                                     GetClusterStatusReply (LastApplied, State)
├── gateway/
│   └── simulator.go               ← 3-gateway concurrent simulator: RateLimitClient
│                                     with lastLeader cache, exponential backoff,
│                                     progress ticker, --limit verify flag
├── cli/
│   └── dashboard.go               ← CLI: status, watch, watch-election, get-quota
│                                     (--linearizable flag), set-policy, consume
│
├── figure8/
│   └── main.go                    ← Figure 8 visualizer: 5-node simulation,
│                                     Step 1-4a/4b, SAFETY VIOLATION vs GUARANTEED
├── scripts/
│   ├── demo.ps1                   ← End-to-end demo: start cluster, simulate, failover
│   ├── verify-phase6.ps1          ← Phase 6 verify: Figure 8 + linearizable read
│   ├── start-cluster.ps1          ← Start 3 nodes in separate windows
│   ├── kill-leader.ps1            ← Find and kill leader for failover test
│   ├── verify-phase2.ps1
│   ├── verify-phase3.ps1
│   └── verify-phase4.ps1
├── data/                          ← Auto-created at runtime
│   ├── node-0.state               ← Persistent Raft state (gob): term, votedFor, log[]
│   ├── node-1.state
│   ├── node-2.state
│   ├── node-0.snapshot            ← QuotaStore snapshot (gob): policies, buckets, lastApplied
│   ├── node-1.snapshot
│   └── node-2.snapshot
```

---

### ngrok-clone

```
ngrok-clone/
├── go.mod
├── server/
│   └── main.go                    ← All-in-one server:
│                                     - Tunnel Manager (createTunnel, deleteTunnel, allocPort)
│                                     - Tunnel Proxy (serveTunnel, ReverseProxy per port)
│                                     - Dashboard API (REST: /api/tunnels, /api/events, /api/stats)
│                                     - SSE broadcaster (real-time push to browsers)
│                                     - Echo server (demo backend on :8888)
│                                     - getOutboundIP() (LAN IP auto-detect)
│
├── client/
│   └── main.go                    ← CLI agent: go run client/main.go http 3000
│                                     registers tunnel via API, keeps process alive
│
├── static/
│   └── index.html                 ← Single-file dashboard (HTML + CSS + JS):
│                                     - Topbar: logo, nav, LAN IP chip, connected dot
│                                     - Sidebar: tunnel list with status, URL, req count
│                                     - Request inspector: list + detail pane (headers, timing)
│                                     - SSE client: EventSource('/api/events')
│                                     - Modal: create tunnel form
│                                     - Toast notifications
│                                     - Keyboard shortcuts (Ctrl+K, Esc)
│
├── testserver.go                  ← Demo web app: auto-selects free port,
│                                     serves page with 3 buttons (Button A/B/C)
```
