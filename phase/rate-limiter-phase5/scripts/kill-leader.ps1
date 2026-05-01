# kill-leader.ps1
# Tìm leader node và kill nó để test failover.
# Chạy từ thư mục gốc: .\scripts\kill-leader.ps1

Write-Host "=== Kill Leader Test ===" -ForegroundColor Yellow
Write-Host ""

# Tìm leader port.
$ports = @(8000, 8001, 8002)
$leaderPort = -1
$leaderNodeId = -1

foreach ($port in $ports) {
    try {
        $result = go run cli/dashboard.go --cluster "localhost:$port,localhost:8001,localhost:8002" status 2>&1
        if ($result -match "LEADER") {
            $nodeIdx = $ports.IndexOf($port)
            $leaderPort = 7000 + $nodeIdx  # Raft port
            $leaderNodeId = $nodeIdx
            break
        }
    } catch {}
}

if ($leaderPort -eq -1) {
    Write-Host "Không tìm thấy leader. Kiểm tra cluster đang chạy không?" -ForegroundColor Red
    exit 1
}

Write-Host "Tìm thấy leader: Node $leaderNodeId (Raft :$leaderPort)" -ForegroundColor Cyan
Write-Host ""
Write-Host "Cluster status TRƯỚC khi kill:" -ForegroundColor White
go run cli/dashboard.go status
Write-Host ""

Write-Host "Killing leader process..." -ForegroundColor Red
# Tìm và kill process đang lắng nghe trên raft port.
$process = Get-NetTCPConnection -LocalPort $leaderPort -State Listen -ErrorAction SilentlyContinue |
           Select-Object -First 1 |
           ForEach-Object { Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue }

if ($process) {
    Stop-Process -Id $process.Id -Force
    Write-Host "✓ Killed process PID=$($process.Id) ($($process.Name))" -ForegroundColor Green
} else {
    Write-Host "Không tìm thấy process. Kill thủ công bằng cách đóng terminal Node $leaderNodeId." -ForegroundColor Yellow
}

Write-Host ""
Write-Host "Đợi cluster bầu leader mới (tối đa 3 giây)..." -ForegroundColor Yellow
Start-Sleep -Seconds 3

Write-Host ""
Write-Host "Cluster status SAU khi kill:" -ForegroundColor White
go run cli/dashboard.go status
Write-Host ""
Write-Host "✓ Nếu thấy leader mới → failover thành công!" -ForegroundColor Green
