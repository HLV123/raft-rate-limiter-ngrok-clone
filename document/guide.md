# ngrok-clone — Hướng dẫn sử dụng chi tiết

---

## Tổng quan

ngrok-clone là tool tạo tunnel HTTP, cho phép expose một service đang chạy trên máy tính của bạn ra một URL công khai trong mạng LAN. Bất kỳ thiết bị nào kết nối cùng WiFi đều có thể truy cập URL đó và thấy đúng nội dung từ máy bạn.

**Ví dụ thực tế:**
- Máy bạn chạy một web app trên `localhost:62157`
- ngrok-clone tạo ra URL `http://192.168.27.101:7003`
- Điện thoại hoặc máy tính khác trong cùng WiFi mở URL đó → thấy web app của bạn
- Dashboard hiển thị mọi request đến theo thời gian thực

---

## Yêu cầu

- Go 1.21 trở lên đã cài trên máy
- Windows (PowerShell), macOS hoặc Linux
- Các thiết bị cần kết nối cùng một mạng WiFi

---

## Cấu trúc thư mục

```
ngrok-clone/
├── server/main.go       ← Server chính (tunnel + dashboard + proxy)
├── client/main.go       ← CLI client (tùy chọn)
├── static/index.html    ← Dashboard UI
├── testserver.go        ← Demo web server để test
└── go.mod
```

---

## Bước 1 — Khởi động ngrok-clone server

Mở **Terminal 1** (PowerShell hoặc Command Prompt), di chuyển vào thư mục project:

```powershell
cd "E:\New folder\ngrok-clone"
```

Chạy server:

```powershell
go run server/main.go
```

**Output mong đợi:**

```
2026/05/01 13:10:08 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
2026/05/01 13:10:08   ngrok-clone server
2026/05/01 13:10:08   Dashboard : http://localhost:4040
2026/05/01 13:10:08   Host IP   : 192.168.27.101  (devices on same WiFi use this)
2026/05/01 13:10:08   Tunnels   : ports 7000+
2026/05/01 13:10:08 ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
2026/05/01 13:10:08 [echo] demo server on :8888
2026/05/01 13:10:08 [tunnel] a175896f  port=7001  local=localhost:8888
2026/05/01 13:10:08   Demo tunnel: http://192.168.27.101:7001 -> localhost:8888
2026/05/01 13:10:08   Try: curl http://192.168.27.101:7001/hello
```

**Giải thích:**
- Server tự phát hiện IP LAN của máy (`192.168.27.101` trong ví dụ này — máy bạn sẽ có IP khác)
- Dashboard mở tại `http://localhost:4040`
- Một tunnel demo được tạo tự động trỏ vào echo server nội bộ ở port `8888`
- Tunnel ports bắt đầu từ `7001`, `7002`, `7003`... tăng dần mỗi tunnel mới

**Terminal 1 giữ nguyên đang chạy, KHÔNG đóng.**

---

## Bước 2 — Khởi động demo web server

Mở **Terminal 2** mới (PowerShell), di chuyển vào thư mục chứa file `testserver.go`:

```powershell
cd "E:\New folder\ngrok-clone"
go run testserver.go
```

**Output mong đợi:**

```
Server running on http://localhost:62157
```

Số port (`62157`) là random, hệ thống tự chọn port trống. Mỗi lần chạy có thể khác nhau.

**Ghi lại số port này** — sẽ dùng ở Bước 3.

Mở browser trên máy bạn, vào `http://localhost:62157` để xác nhận demo server đang chạy. Bạn sẽ thấy trang web đơn giản với tiêu đề **"Running on port 62157"** và 3 nút: **Button A**, **Button B**, **Button C**.

**Terminal 2 giữ nguyên đang chạy, KHÔNG đóng.**

---

## Bước 3 — Mở Dashboard

Mở browser trên máy bạn, vào địa chỉ:

```
http://localhost:4040
```

**Giao diện Dashboard hiển thị:**

### Topbar (thanh trên cùng)
- **Logo** `ngrok-clone` màu trắng, chữ `-clone` màu xanh lá ở góc trái
- **Nav tabs**: `Tunnels` | `Traffic` | `Overview`
- **LAN IP chip**: hiển thị `LAN IP: 192.168.27.101` — đây là IP máy bạn trong mạng WiFi
- **Connected dot**: chấm tròn xanh nhấp nháy kèm chữ `connected` — xác nhận dashboard đang kết nối real-time với server
- **Nút `+ New Tunnel`** màu xanh lá ở góc phải

### Sidebar trái — Active Tunnels
Hiển thị danh sách tunnels đang hoạt động. Ban đầu có 1 tunnel demo được tạo tự động:

```
[http]  a175896f
http://192.168.27.101:7001
→ localhost:8888   0 req
```

- Badge `http` màu xanh lá = protocol
- ID rút gọn 8 ký tự
- URL công khai màu xanh lá (IP) và xám (port)
- Địa chỉ local đang được forward đến
- Số requests đã xử lý

### Vùng content chính — Welcome screen
Hiển thị hướng dẫn ngắn:
```
Select a tunnel

How it works:
1. Create a tunnel → get a public URL
2. Share the URL with anyone on same WiFi
3. Traffic is forwarded to your local service
4. Inspect every request in real-time here

[Create your first tunnel]
```

---

## Bước 4 — Tạo tunnel cho demo server

### Cách 1: Qua UI (khuyến nghị)

Trong dashboard, click nút **`+ New Tunnel`** ở góc phải topbar.

**Modal "New Tunnel" xuất hiện:**
- Tiêu đề: **New Tunnel**
- Mô tả: "Forward traffic from a public URL to your local service"
- **Ô Local Address**: nhập `localhost:62157` (thay 62157 bằng port thực của testserver)
- **Dropdown Protocol**: chọn `HTTP`
- Phần gợi ý CLI:
  ```
  # What this does:
  public URL ──► your local service
  ```
- Nút **Cancel** và nút **Start Tunnel** màu xanh lá

Nhập `localhost:62157` vào ô Local Address, giữ nguyên HTTP, click **Start Tunnel**.

**Kết quả sau khi tạo:**

Modal đóng lại. Sidebar bên trái xuất hiện thêm tunnel mới:

```
[http]  15ba2b4f
http://192.168.27.101:7003
→ localhost:62157   0 req
```

Tunnel mới được chọn tự động, vùng content chính chuyển sang màn hình chi tiết.

**Toast notification** xuất hiện ở góc dưới phải:
```
✓ Tunnel created: http://192.168.27.101:7003
```

### Cách 2: Qua API (terminal)

Trong Terminal 2 hoặc mở Terminal 3 mới:

```powershell
Invoke-WebRequest -Uri http://localhost:4040/api/tunnels `
  -Method POST `
  -ContentType "application/json" `
  -Body '{"local_addr":"localhost:62157","proto":"http"}' |
  Select-Object -ExpandProperty Content
```

---

## Bước 5 — Màn hình chi tiết Tunnel

Sau khi tạo và chọn tunnel, dashboard hiển thị:

### Header chi tiết
```
Tunnels / 15ba2b4f

http://192.168.27.101:7003          [Copy URL]  [Delete]
● online   Requests: 0   Age: 5s   → localhost:62157
```

- URL hiển thị lớn: IP màu xanh lá, port màu xám
- Status dot xanh `online`
- Số requests realtime
- Thời gian tunnel đã tồn tại
- Địa chỉ local đang được forward

### Tabs
- **Requests** (tab đang active, gạch chân xanh) — hiển thị danh sách requests
- **Overview** — thống kê và hướng dẫn sử dụng

### Tab Requests — trạng thái ban đầu
```
CAPTURED REQUESTS                          [Clear]

        Waiting for requests…
  Try opening the tunnel URL in your browser
```

Phần bên phải hiển thị:
```
  [icon clipboard]
  Select a request to inspect
```

---

## Bước 6 — Gửi URL cho thiết bị khác

URL cần gửi là:
```
http://192.168.27.101:7003
```

Thay `192.168.27.101` bằng IP thực hiển thị trên dashboard của bạn.

**Cách gửi URL:**
- Nhắn tin qua Zalo, Messenger, WhatsApp, Telegram
- Gửi qua email
- Hoặc click **Copy URL** trên dashboard — URL được copy vào clipboard, paste vào bất kỳ đâu

**Điều kiện bắt buộc:** thiết bị nhận phải kết nối **cùng mạng WiFi** với máy tính đang chạy ngrok-clone server.

---

## Bước 7 — Truy cập từ thiết bị khác và thao tác

Trên điện thoại hoặc máy tính khác đang kết nối cùng WiFi, mở browser và nhập:

```
http://192.168.27.101:7003
```

**Trang web demo hiển thị:**
```
Running on port 62157

[Button A]  [Button B]  [Button C]
```

Bấm lần lượt **Button A**, **Button B**, **Button C**.

Mỗi lần bấm, trang hiển thị dòng chữ bên dưới các nút:
- Bấm Button A → `Button A clicked`
- Bấm Button B → `Button B clicked`
- Bấm Button C → `Button C clicked`

---

## Bước 8 — Quan sát Dashboard real-time

Quay lại máy tính chạy ngrok-clone, nhìn vào browser đang mở dashboard tại `http://localhost:4040`.

### Sidebar cập nhật ngay lập tức
```
[http]  15ba2b4f
http://192.168.27.101:7003
→ localhost:62157   4 req
```
Số `4 req` tăng lên sau mỗi request (load trang = 1 req, mỗi button click = 1 req).

### Danh sách Captured Requests — cột trái inspector

Mỗi request xuất hiện ngay khi thiết bị khác gửi, theo thứ tự mới nhất lên trên:

```
[GET]  /          200   13:15:42   45ms
[GET]  /          200   13:15:43   12ms
[GET]  /          200   13:15:44   11ms
[GET]  /          200   13:15:45   10ms
```

Mỗi dòng gồm:
- **Method badge**: `GET` màu xanh dương, `POST` màu xanh lá, `DELETE` màu đỏ...
- **Path**: đường dẫn request (`/`, `/api/data`...)
- **Status code**: `200` màu xanh lá, `404` màu đỏ, `302` màu vàng
- **Timestamp**: giờ:phút:giây
- **Duration**: thời gian xử lý tính bằng milliseconds

### Request Detail — cột phải inspector

Click vào bất kỳ request nào trong danh sách, cột phải hiển thị chi tiết đầy đủ:

**Summary:**
```
Method      GET
Path        /
Status      200
Duration    45ms
Remote      192.168.27.105:54321    ← IP của thiết bị gửi request
Time        01/05/2026, 13:15:42
Bytes in    0 B
Bytes out   1.2 KB
```

**Request Headers:**
```
Accept              text/html,application/xhtml+xml...
Accept-Encoding     gzip, deflate
Accept-Language     vi-VN,vi;q=0.9,en-US;q=0.8
Connection          keep-alive
Host                192.168.27.101:7003
User-Agent          Mozilla/5.0 (iPhone; CPU iPhone OS 17_0...)
```

Từ `User-Agent` có thể biết thiết bị nào đang gửi request (iPhone, Android, Chrome, Firefox...).

### Header stats cập nhật realtime

```
http://192.168.27.101:7003          [Copy URL]  [Delete]
● online   Requests: 4   Age: 2m   → localhost:62157
```

Số `Requests: 4` tăng dần theo thời gian thực.

---

## Bước 9 — Tab Overview

Click tab **Overview** để xem thống kê tổng hợp:

```
Total Requests    Data In       Data Out
      4              0 B          4.8 KB
   all time       received         sent
```

**Tunnel Info:**
```
Tunnel ID      15ba2b4f
Public URL     http://192.168.27.101:7003
Public Port    7003
Local Address  localhost:62157
Protocol       http
Status         online
Created        01/05/2026, 13:15:37
```

**How to use:**
```
# Share with anyone on the same WiFi:
open  http://192.168.27.101:7003

# Test with curl:
curl  http://192.168.27.101:7003/
curl  http://192.168.27.101:7003/api/data

# Send to a friend on same network:
URL = http://192.168.27.101:7003
```

---

## Bước 10 — Xóa tunnel

Khi không cần tunnel nữa, click nút **Delete** màu đỏ ở góc phải header.

**Xác nhận:** browser hỏi `Delete this tunnel?` → click OK.

**Kết quả:**
- Tunnel biến mất khỏi sidebar
- Toast thông báo: `Tunnel deleted`
- Port `7003` được giải phóng
- Thiết bị khác truy cập URL cũ sẽ nhận lỗi connection refused

---

## Tóm tắt các thao tác

| Thao tác | Thực hiện ở đâu |
|----------|----------------|
| Khởi động server | Terminal 1: `go run server/main.go` |
| Khởi động demo server | Terminal 2: `go run testserver.go` |
| Mở dashboard | Browser: `http://localhost:4040` |
| Tạo tunnel | Click `+ New Tunnel` → nhập local address → Start Tunnel |
| Copy URL chia sẻ | Click `Copy URL` trong header tunnel |
| Xem requests live | Tab Requests → click từng request để xem chi tiết |
| Xem thống kê | Tab Overview |
| Xóa tunnel | Click `Delete` → xác nhận |

---

## Troubleshooting

**Thiết bị khác không vào được URL:**
- Kiểm tra cả hai thiết bị cùng một mạng WiFi (không phải 4G/5G)
- Tắt Windows Firewall hoặc thêm exception cho port `7003`
- Kiểm tra IP đúng chưa (xem `LAN IP` trên topbar dashboard)

**Dashboard hiển thị `reconnecting...`:**
- Terminal 1 chạy server có thể bị crash — kiểm tra và restart
- Refresh browser sau khi server restart

**502 Bad Gateway khi mở URL:**
- Demo server (Terminal 2) đã bị dừng — chạy lại `go run testserver.go`
- Kiểm tra port trong tunnel (`localhost:62157`) khớp với port demo server đang chạy

**Port bị chiếm:**
- Server dùng port `7001+` cho tunnels, `4040` cho dashboard, `8888` cho echo server
- Nếu bị conflict, thêm flag: `go run server/main.go -port 5050 -start-port 8000`
