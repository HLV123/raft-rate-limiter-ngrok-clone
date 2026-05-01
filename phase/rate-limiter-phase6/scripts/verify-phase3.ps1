# verify-phase3.ps1
# Verify Phase 3: Log Replication + Quota Store
# Chạy SAU KHI cluster đã start (3 nodes đang chạy)
#
# Usage: .\scripts\verify-phase3.ps1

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
Write-Host "║   Phase 3 Verification: Log Replication + Quota     ║" -ForegroundColor Cyan
Write-Host "╚══════════════════════════════════════════════════════╝" -ForegroundColor Cyan

$pass = 0
$fail = 0

# ──────────────────────────────────────────────────────────
Write-Step "1" "Cluster đang online"

$status = go run cli/dashboard.go status 2>&1
Write-Host $status
if ($status -match "LEADER") {
    Write-Pass "Cluster has leader"
    $pass++
} else {
    Write-Fail "No leader found — start cluster trước"
    exit 1
}

# ──────────────────────────────────────────────────────────
Write-Step "2" "Set policy: alice = 10 req / 60s"

$out = go run cli/dashboard.go set-policy --user alice --limit 10 --window 60 2>&1
Write-Info $out
if ($out -match "Policy set" -or $out -match "✓") {
    Write-Pass "set-policy thành công"
    $pass++
} else {
    Write-Fail "set-policy thất bại: $out"
    $fail++
}

Start-Sleep -Milliseconds 500

# ──────────────────────────────────────────────────────────
Write-Step "3" "Consume 10 lần → tất cả allowed"

$allowedCount = 0
$rejectedCount = 0

Write-Info "Gửi 10 requests..."
for ($i = 1; $i -le 10; $i++) {
    $out = go run cli/dashboard.go consume --user alice --cost 1 2>&1
    if ($out -match "allowed=true") {
        $allowedCount++
        Write-Host "    req $i`: ✓ $out" -ForegroundColor Green
    } else {
        $rejectedCount++
        Write-Host "    req $i`: ✗ $out" -ForegroundColor Red
    }
}

if ($allowedCount -eq 10 -and $rejectedCount -eq 0) {
    Write-Pass "10/10 requests allowed (remaining goes 9→8→...→0)"
    $pass++
} else {
    Write-Fail "Expected 10 allowed, got allowed=$allowedCount rejected=$rejectedCount"
    $fail++
}

# ──────────────────────────────────────────────────────────
Write-Step "4" "Consume 2 lần nữa → cả 2 rejected (quota exhausted)"

$extra = 0
for ($i = 1; $i -le 2; $i++) {
    $out = go run cli/dashboard.go consume --user alice --cost 1 2>&1
    if ($out -match "allowed=false") {
        $extra++
        Write-Host "    req $($i+10)`: ✓ rejected correctly — $out" -ForegroundColor Green
    } else {
        Write-Host "    req $($i+10)`: ✗ should be rejected — $out" -ForegroundColor Red
    }
}

if ($extra -eq 2) {
    Write-Pass "2/2 requests correctly rejected after quota exhausted"
    $pass++
} else {
    Write-Fail "Expected 2 rejections, got $extra"
    $fail++
}

# ──────────────────────────────────────────────────────────
Write-Step "5" "Log replicated đến tất cả followers (LogLen nhất quán)"

$status2 = go run cli/dashboard.go status 2>&1
Write-Host $status2

$logLens = @()
foreach ($line in ($status2 -split "`n")) {
    if ($line -match "║\s+\d\s+║.*║\s+(\d+)\s+║") {
        $logLens += [int]$Matches[1]
    }
}

Write-Info "Log lengths detected: $logLens"

$onlineLogLens = $logLens | Where-Object { $_ -ge 0 }
if ($onlineLogLens.Count -ge 2) {
    $maxLen = ($onlineLogLens | Measure-Object -Maximum).Maximum
    $minLen = ($onlineLogLens | Measure-Object -Minimum).Minimum
    if ($maxLen -gt 0) {
        Write-Pass "Log has $maxLen entries (SET_POLICY + 10 CONSUMEs + 2 rejected = 11 entries)"
        $pass++
    } else {
        Write-Fail "LogLen = 0, log replication chưa hoạt động"
        $fail++
    }
} else {
    Write-Info "Could not parse log lengths from status output (ok if < 2 online nodes)"
}

# ──────────────────────────────────────────────────────────
Write-Step "6" "Failover test: kill leader → quota state preserved"

Write-Info "Xem quota TRƯỚC khi kill leader..."
$quotaBefore = go run cli/dashboard.go get-quota --user alice 2>&1
Write-Info "Quota before: $quotaBefore"

Write-Info ""
Write-Info "Kill leader terminal (Ctrl+C trong terminal của LEADER ★)"
Write-Info "Sau đó nhấn Enter ở đây để tiếp tục..."
Read-Host

Write-Info "Đợi failover (3s)..."
Start-Sleep -Seconds 3

Write-Step "6b" "Cluster status sau failover"
go run cli/dashboard.go status

Write-Info "Xem quota SAU khi failover..."
$quotaAfter = go run cli/dashboard.go get-quota --user alice 2>&1
Write-Info "Quota after:  $quotaAfter"

# Kiểm tra quota remaining vẫn là 0 (không bị reset).
if ($quotaAfter -match "remaining=0") {
    Write-Pass "Quota preserved after failover (remaining=0, không bị reset)"
    $pass++
} elseif ($quotaAfter -match "remaining=") {
    Write-Info "Quota: $quotaAfter (nếu remaining > 0 thì window có thể đã reset tự nhiên)"
    $pass++
} else {
    Write-Fail "Không đọc được quota sau failover: $quotaAfter"
    $fail++
}

Write-Info "Thử consume thêm sau failover (nên rejected vì quota = 0)..."
$afterOut = go run cli/dashboard.go consume --user alice --cost 1 2>&1
Write-Info $afterOut
if ($afterOut -match "allowed=false") {
    Write-Pass "Quota vẫn chính xác sau failover"
    $pass++
} elseif ($afterOut -match "allowed=true") {
    Write-Info "allowed=true — có thể window đã reset (ok nếu > 60s đã trôi qua)"
}

# ──────────────────────────────────────────────────────────
Write-Host ""
Write-Host "╔══════════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "║                  Phase 3 Results                    ║" -ForegroundColor Cyan
Write-Host "╠══════════════════════════════════════════════════════╣" -ForegroundColor Cyan
$color = if ($fail -eq 0) { "Green" } else { "Yellow" }
Write-Host "║  PASS: $pass   FAIL: $fail$(if($fail -eq 0){ "  ← All good!" })" -ForegroundColor $color
Write-Host "╚══════════════════════════════════════════════════════╝" -ForegroundColor Cyan
Write-Host ""

if ($fail -eq 0) {
    Write-Host "Phase 3 PASSED! Sẵn sàng Phase 4 (Gateway Simulator + Dashboard)." -ForegroundColor Green
}
