# Tại sao làm ngrok-clone sau Phase 6

Phase 6 kết thúc với một distributed rate limiter hoạt động đúng — Raft tự viết, quota chính xác qua failover, linearizable read, Figure 8 visualizer. Về mặt kỹ thuật, mục tiêu đã đạt.

Nhưng toàn bộ 6 phases là backend thuần. Không có giao diện. Không có người dùng thật. Không có cảm giác của một thứ gì đó *dùng được*.

---

## Vấn đề

Distributed systems thường chỉ tồn tại dưới dạng:
- Terminal logs
- JSON responses
- Test harness output

Không ai nhìn vào `allowed=50/50` trong terminal và cảm thấy hệ thống đang *hoạt động*. Họ cảm thấy điều đó khi thấy request stream vào dashboard, số đếm thay đổi real-time, màu đỏ xuất hiện khi quota hết.

---

## Lý do chọn ngrok-clone

Cần một project có:
1. **Networking thật** — không phải mock, phải có traffic thật đi qua
2. **UI có thể quan sát được** — thấy hệ thống đang sống
3. **Dùng được ngay** — gửi link cho người khác, họ mở được luôn
4. **Đủ nhỏ** — không mất cả tháng để build

ngrok-clone fit cả 4. Quan trọng hơn, nó dùng đúng những thứ vừa học:

- **Reverse proxy** — tương tự cách leader forward requests đến local service
- **Real-time events** — SSE thay cho polling, cùng tư duy với applyLoop trong Raft
- **State management** — tunnel registry giống QuotaStore, mỗi event thay đổi state và broadcast đến clients
- **Concurrency** — mỗi tunnel là một goroutine độc lập, cùng pattern với Raft peers

---

## Kết quả

Sau khi làm ngrok-clone, có thể ngồi ở một quán cà phê, mở máy tính, chạy một local web app, tạo tunnel, gửi link cho người ngồi đối diện — họ mở điện thoại và thấy đúng cái web app đó.

Đó là cảm giác mà 6 phases Raft không cho được, dù về mặt kỹ thuật phức tạp hơn nhiều.

Hai project bổ sung cho nhau: một cái dạy cách hệ thống phân tán đồng thuận với nhau, một cái dạy cách traffic thật chạy qua network như thế nào.
