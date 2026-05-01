# Distributed Rate Limiter — Raft from Scratch

Một distributed rate limiter tự viết từ đầu bằng Go, không dùng framework hay thư viện ngoài. Bên dưới là thuật toán Raft tự implement: leader election, log replication, crash recovery, linearizable read.

Kèm theo là **ngrok-clone** — một tunnel tool nhỏ expose local service ra LAN, có dashboard real-time theo style của ngrok.

---

## Tại sao làm project này

Tôi muốn hiểu distributed systems không phải qua tutorial mà qua việc tự viết và tự break.

Có một loại hiểu biết chỉ có được khi tự ngồi debug tại sao 2 nodes đang có 2 giá trị quota khác nhau lúc 2 giờ sáng. Đọc paper thì biết Raft có leader election — nhưng chỉ khi tự viết `electionTimerLoop` và phát hiện ra bug sample timeout mỗi 10ms khiến election không bao giờ xảy ra, lúc đó mới thực sự hiểu tại sao random timeout lại quan trọng.

Tương tự với Figure 8 trong Raft paper. Đọc thì thấy có vẻ hợp lý. Nhưng phải tự viết simulation 5 nodes, tự trace qua 4 steps, tự thấy committed entry bị overwrite — lúc đó mới hiểu tại sao rule "chỉ commit entries của currentTerm" không phải là arbitrary constraint mà là điều kiện sống còn của safety.

Mục tiêu không phải ra một production system. Mục tiêu là sau project này, khi ai đó hỏi "tại sao Raft không commit entries từ term cũ dù có majority?" — có thể giải thích bằng tay, không cần tra Google.

---

## Vấn đề cần giải quyết

Khi một API service chạy nhiều instance (scale out), rate limiting per-instance không đủ:

```
User X gửi 100 req/s
    ├── 34 req → api-gateway-1 (limit: 50/s → OK)
    ├── 33 req → api-gateway-2 (limit: 50/s → OK)
    └── 33 req → api-gateway-3 (limit: 50/s → OK)

Kết quả: User X gửi 100 req/s nhưng không bị block → rate limit vô nghĩa
```

**Giải pháp**: Distributed Rate Limiter — một cluster 3 nodes dùng Raft consensus để đồng thuận về số request còn lại của mỗi user, chính xác across toàn bộ fleet.

### Sản phẩm cuối

```
api-gateway-1 ──┐
api-gateway-2 ──┤──► rate-limiter cluster (3 nodes, Raft bên trong)
api-gateway-3 ──┘
                        ↓
              "User X: còn 47/100 req"  ← consistent trên cả 3 nodes
```

- **Rate limiter cluster**: 3 process Go, Raft consensus, fault-tolerant
- **Gateway simulator**: script giả lập 3 gateway gửi request đồng thời
- **Dashboard CLI**: xem real-time quota của từng user
- **Demo**: kill 1 node, cluster vẫn serve, quota không sai

## Kết quả đo được

```
Throughput        284 req/s  (3 gateways concurrent)
Avg latency       10ms per request
Failover time     < 1s       (yêu cầu < 2s)
Quota accuracy    allowed=50/50 qua failover — 0 double-count, 0 errors
Catch-up speed    242 log entries trong 5 giây sau restart
```

---

## ngrok-clone

Một tunnel tool nhỏ expose local HTTP service ra LAN. Kèm dashboard real-time theo style của ngrok.

```
Phone / Laptop (same WiFi)
    opens http://192.168.x.x:7003
           │
           ▼
   ngrok-clone server (0.0.0.0)
    - allocates port per tunnel
    - reverse proxy to local service
    - logs every request
    - SSE push to dashboard
           │
           ▼
   localhost:3000  (your local app)
```
---

## Tech stack

Go · net/rpc · encoding/gob · net/http · net/http/httputil · SSE · không thư viện ngoài
