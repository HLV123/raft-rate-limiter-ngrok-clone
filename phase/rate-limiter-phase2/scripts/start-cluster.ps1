# start-cluster.ps1
# Khởi động 3 Raft nodes trong 3 cửa sổ PowerShell riêng biệt.
# Chạy từ thư mục gốc của project: .\scripts\start-cluster.ps1

param(
    [string]$DataDir = ".\data"
)

Write-Host "=== Distributed Rate Limiter — Start Cluster ===" -ForegroundColor Cyan
Write-Host ""

# Tạo data directory.
if (-not (Test-Path $DataDir)) {
    New-Item -ItemType Directory -Path $DataDir -Force | Out-Null
    Write-Host "Created data directory: $DataDir" -ForegroundColor Green
}

Write-Host "Khởi động 3 nodes..." -ForegroundColor Yellow
Write-Host "  Node 0: Raft :7000  API :8000"
Write-Host "  Node 1: Raft :7001  API :8001"
Write-Host "  Node 2: Raft :7002  API :8002"
Write-Host ""

# Start Node 0
Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$PWD'; Write-Host '[Node 0]' -ForegroundColor Green; go run main.go --id 0 --port :7000 --peers :7001,:7002 --data $DataDir"
) -WindowStyle Normal

Start-Sleep -Milliseconds 500

# Start Node 1
Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$PWD'; Write-Host '[Node 1]' -ForegroundColor Blue; go run main.go --id 1 --port :7001 --peers :7000,:7002 --data $DataDir"
) -WindowStyle Normal

Start-Sleep -Milliseconds 500

# Start Node 2
Start-Process powershell -ArgumentList @(
    "-NoExit",
    "-Command",
    "cd '$PWD'; Write-Host '[Node 2]' -ForegroundColor Magenta; go run main.go --id 2 --port :7002 --peers :7000,:7001 --data $DataDir"
) -WindowStyle Normal

Write-Host "Đã khởi động 3 cửa sổ PowerShell." -ForegroundColor Green
Write-Host ""
Write-Host "Đợi cluster bầu leader (khoảng 1-2 giây)..." -ForegroundColor Yellow
Start-Sleep -Seconds 3

Write-Host ""
Write-Host "Kiểm tra cluster status:" -ForegroundColor Cyan
Write-Host "  go run cli/dashboard.go status" -ForegroundColor White
Write-Host ""
Write-Host "Dashboard real-time:" -ForegroundColor Cyan
Write-Host "  go run cli/dashboard.go watch" -ForegroundColor White
Write-Host ""
Write-Host "Set quota policy:" -ForegroundColor Cyan
Write-Host "  go run cli/dashboard.go set-policy --user alice --limit 100 --window 60" -ForegroundColor White
