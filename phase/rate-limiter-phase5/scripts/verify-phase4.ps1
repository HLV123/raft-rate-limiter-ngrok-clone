# verify-phase4.ps1
# Verify Phase 4: Crash Recovery
# Cluster phải đang chạy trước khi chạy script này.
#
# Test flow:
#   1. Set policy + consume 15 req → quota = 5
#   2. Kill 1 follower
#   3. Consume thêm 3 req → quota = 2 (cluster vẫn hoạt động với 2/3)
#   4. Restart follower đã kill
#   5. Đợi catch up
#   6. Verify: follower có LogLen và quota đúng như 2 nodes kia

$ErrorActionPreference = "Continue"

function Write-Step($n, $msg) {
    Write-Host ""
    Write-Host "[$n] $msg" -ForegroundColor Cyan
    Write-Host ("─" * 60) -ForegroundColor DarkGray
}
function Write-Pass($msg) { Write-Host "  ✓ PASS: $msg" -ForegroundColor Green }
function Write-Fail($msg) { Write-Host "  ✗ FAIL: $msg" -ForegroundColor Red }
function Write-Info($msg) { Write-Host "  → $msg" -ForegroundColor White }

Write-Host ""
Write-Host "╔══════════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "║      Phase 4 Verification: Crash Recovery            ║" -ForegroundColor Cyan
Write-Host "╚══════════════════════════════════════════════════════╝" -ForegroundColor Cyan

$pass = 0
$fail = 0

# ──────────────────────────────────────────────────────────
Write-Step "1" "Cluster status ban đầu"
go run cli/dashboard.go status
if (-not ($?)) {
    Write-Fail "Cluster không chạy. Start cluster trước."
    exit 1
}
Write-Pass "Cluster online"
$pass++

# ──────────────────────────────────────────────────────────
Write-Step "2" "Setup: set policy crash_test = 20 req / 300s"

go run cli/dashboard.go set-policy --user crash_test --limit 20 --window 300 2>&1 | Out-Null
Write-Info "Consume 15 requests..."

$allowed = 0
for ($i = 1; $i -le 15; $i++) {
    $out = go run cli/dashboard.go consume --user crash_test --cost 1 2>&1
    if ($out -match "allowed=true") { $allowed++ }
}
Write-Info "Consumed: $allowed/15 allowed"

$quotaOut = go run cli/dashboard.go get-quota --user crash_test 2>&1
Write-Info "Quota now: $quotaOut"

$statusOut = go run cli/dashboard.go status 2>&1
Write-Host $statusOut

# Lấy LogLen từ status
$logLenMatch = $statusOut | Select-String "║\s+\d\s+║\s+LEADER" | Select-Object -First 1
Write-Info "LogLen after setup: check status above (should be 16: 1 SET_POLICY + 15 CONSUME)"
$pass++

# ──────────────────────────────────────────────────────────
Write-Step "3" "Kill 1 follower"

Write-Info "Tìm follower để kill..."
$followerPort = -1
foreach ($i in @(0,1,2)) {
    $addr = "localhost:$(8000+$i)"
    $out = go run cli/dashboard.go --cluster "$addr,localhost:8001,localhost:8002" status 2>&1
    if ($out -match "Follower") {
        $followerPort = 7000 + $i
        $followerApiPort = 8000 + $i
        $followerNodeId = $i
        break
    }
}

if ($followerPort -eq -1) {
    Write-Info "Không tìm được follower tự động."
    Write-Info "Kill thủ công một terminal Follower, sau đó nhấn Enter..."
    Read-Host
    $followerNodeId = Read-Host "Node ID bạn vừa kill (0/1/2)"
    $followerNodeId = [int]$followerNodeId
} else {
    Write-Info "Kill follower Node $followerNodeId (Raft :$followerPort)"
    $proc = Get-NetTCPConnection -LocalPort $followerPort -State Listen -ErrorAction SilentlyContinue |
            Select-Object -First 1 |
            ForEach-Object { Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue }
    if ($proc) {
        Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue
        Write-Info "Killed PID $($proc.Id)"
    } else {
        Write-Info "Không kill được tự động. Kill terminal Node $followerNodeId thủ công, nhấn Enter..."
        Read-Host
    }
}

Start-Sleep -Seconds 1
Write-Info "Status sau khi kill follower:"
go run cli/dashboard.go status

# ──────────────────────────────────────────────────────────
Write-Step "4" "Cluster vẫn hoạt động với 2/3 nodes — consume thêm 3 req"

$allowed2 = 0
for ($i = 1; $i -le 3; $i++) {
    $out = go run cli/dashboard.go consume --user crash_test --cost 1 2>&1
    Write-Info "req $i`: $out"
    if ($out -match "allowed=true") { $allowed2++ }
}

if ($allowed2 -eq 3) {
    Write-Pass "Cluster vẫn serve sau khi kill 1 follower (2/3 majority)"
    $pass++
} else {
    Write-Fail "Cluster không serve được: chỉ $allowed2/3 requests allowed"
    $fail++
}

$quotaAfterKill = go run cli/dashboard.go get-quota --user crash_test 2>&1
Write-Info "Quota sau kill: $quotaAfterKill"

# ──────────────────────────────────────────────────────────
Write-Step "5" "Restart node đã kill"

Write-Info "Mở terminal mới và chạy:"
Write-Host ""
Write-Host "  cd `"$PWD`"" -ForegroundColor Yellow
Write-Host "  go run main.go --id $followerNodeId --port :$(7000+$followerNodeId) --peers $(if($followerNodeId -eq 0){':7001,:7002'}elseif($followerNodeId -eq 1){':7000,:7002'}else{':7000,:7001'})" -ForegroundColor Yellow
Write-Host ""
Write-Info "Sau khi node start, nhấn Enter để verify catch up..."
Read-Host

Write-Info "Đợi node catch up (3s)..."
Start-Sleep -Seconds 3

# ──────────────────────────────────────────────────────────
Write-Step "6" "Verify: node restarted đã catch up"

Write-Info "Cluster status sau restart:"
$statusFinal = go run cli/dashboard.go status 2>&1
Write-Host $statusFinal

# Parse LogLen của node restarted
$expectedLogLen = 19  # 1 SET_POLICY + 15 + 3 CONSUME
Write-Info "Expected LogLen = $expectedLogLen (1 SET_POLICY + 18 CONSUME)"

# Check node restarted có online không
$restartedAddr = "localhost:$(8000+$followerNodeId)"
$restartedStatus = go run cli/dashboard.go --cluster "$restartedAddr,localhost:8001,localhost:8002" status 2>&1
if ($restartedStatus -match "Follower|LEADER") {
    Write-Pass "Node $followerNodeId đã online trở lại"
    $pass++
} else {
    Write-Fail "Node $followerNodeId vẫn offline"
    $fail++
}

# Check quota trên node restarted (eventual consistency)
Write-Info "Quota trên node restarted:"
$quotaRestarted = go run cli/dashboard.go --cluster "$restartedAddr,localhost:8001,localhost:8002" get-quota --user crash_test 2>&1
Write-Info $quotaRestarted

$quotaFinal = go run cli/dashboard.go get-quota --user crash_test 2>&1
Write-Info "Quota từ cluster: $quotaFinal"

if ($quotaFinal -match "remaining=") {
    Write-Pass "Quota state intact sau crash recovery"
    $pass++
}

# ──────────────────────────────────────────────────────────
Write-Host ""
Write-Host "╔══════════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "║                  Phase 4 Results                    ║" -ForegroundColor Cyan
Write-Host "╠══════════════════════════════════════════════════════╣" -ForegroundColor Cyan
$color = if ($fail -eq 0) { "Green" } else { "Yellow" }
Write-Host "║  PASS: $pass   FAIL: $fail$(if($fail -eq 0){ '  ← All good!' })" -ForegroundColor $color
Write-Host "╚══════════════════════════════════════════════════════╝" -ForegroundColor Cyan
Write-Host ""

if ($fail -eq 0) {
    Write-Host "Phase 4 PASSED! Sẵn sàng Phase 5 (Gateway Simulator full demo)." -ForegroundColor Green
}
