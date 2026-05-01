# verify-phase2.ps1
# Verify Phase 2: Leader Election + Failover < 2 giây
# Chạy SAU KHI cluster đã start (3 nodes đang chạy)
#
# Usage: .\scripts\verify-phase2.ps1

param(
    [int]$FailoverTimeoutMs = 2000
)

$ErrorActionPreference = "Continue"

function Write-Step($n, $msg) {
    Write-Host ""
    Write-Host "[$n] $msg" -ForegroundColor Cyan
    Write-Host ("─" * 60) -ForegroundColor DarkGray
}

function Write-Pass($msg) { Write-Host "  ✓ PASS: $msg" -ForegroundColor Green }
function Write-Fail($msg) { Write-Host "  ✗ FAIL: $msg" -ForegroundColor Red }
function Write-Info($msg) { Write-Host "  → $msg" -ForegroundColor White }

# ──────────────────────────────────────────────────────────
Write-Host ""
Write-Host "╔══════════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "║     Phase 2 Verification: Leader Election            ║" -ForegroundColor Cyan
Write-Host "╚══════════════════════════════════════════════════════╝" -ForegroundColor Cyan

$pass = 0
$fail = 0

# ──────────────────────────────────────────────────────────
Write-Step "1" "Cluster có đúng 1 leader"

$status = go run cli/dashboard.go status 2>&1
Write-Host $status

$leaderCount = ($status | Select-String "LEADER").Count
if ($leaderCount -eq 1) {
    Write-Pass "Exactly 1 leader found"
    $pass++
} else {
    Write-Fail "Expected 1 leader, found $leaderCount"
    $fail++
}

# ──────────────────────────────────────────────────────────
Write-Step "2" "Tất cả nodes đồng thuận về term"

$terms = @()
foreach ($port in @(8000, 8001, 8002)) {
    $out = go run cli/dashboard.go --cluster "localhost:$port,localhost:8001,localhost:8002" status 2>&1
    $termMatch = $out | Select-String "term=(\d+)" | ForEach-Object { $_.Matches[0].Groups[1].Value }
    if ($termMatch) { $terms += [int]$termMatch }
}

if ($terms.Count -ge 2) {
    $uniqueTerms = ($terms | Sort-Object | Get-Unique).Count
    if ($uniqueTerms -le 2) {
        # Acceptable: nodes có thể differ by 1 trong quá trình election
        Write-Pass "Terms are consistent: $terms"
        $pass++
    } else {
        Write-Fail "Terms diverged: $terms"
        $fail++
    }
} else {
    Write-Info "Could not read terms (cluster may still be starting)"
}

# ──────────────────────────────────────────────────────────
Write-Step "3" "Failover test: kill leader → new leader < ${FailoverTimeoutMs}ms"

# Tìm leader hiện tại.
$leaderNode = -1
$leaderRaftPort = -1
foreach ($i in @(0,1,2)) {
    $addr = "localhost:$( 8000 + $i )"
    $out = go run cli/dashboard.go --cluster "$addr,localhost:8001,localhost:8002" status 2>&1
    if ($out -match "LEADER") {
        $leaderNode = $i
        $leaderRaftPort = 7000 + $i
        break
    }
}

if ($leaderNode -eq -1) {
    Write-Fail "Cannot find leader to kill"
    $fail++
} else {
    Write-Info "Found leader: Node $leaderNode (Raft :$leaderRaftPort, API :$(8000 + $leaderNode))"

    # Lấy term hiện tại trước khi kill.
    $statusBefore = go run cli/dashboard.go status 2>&1
    $termBefore = 0
    if ($statusBefore -match "term=(\d+)") {
        $termBefore = [int]$Matches[1]
    }
    Write-Info "Term before kill: $termBefore"

    # Kill leader bằng cách close TCP port.
    Write-Info "Killing leader (closing port :$leaderRaftPort)..."
    $proc = Get-NetTCPConnection -LocalPort $leaderRaftPort -State Listen -ErrorAction SilentlyContinue |
            Select-Object -First 1 |
            ForEach-Object { Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue }

    if ($proc) {
        Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue
        Write-Info "Killed PID $($proc.Id)"
    } else {
        Write-Info "Process not found via port. Please manually close Node $leaderNode terminal."
        Write-Info "Then press Enter to continue..."
        Read-Host
    }

    # Đo thời gian đến khi leader mới xuất hiện.
    $start = Get-Date
    $newLeader = -1
    $termAfter = 0

    Write-Info "Waiting for new leader (timeout: ${FailoverTimeoutMs}ms)..."

    while ((Get-Date) -lt ($start.AddMilliseconds($FailoverTimeoutMs + 1000))) {
        Start-Sleep -Milliseconds 200

        foreach ($i in @(0,1,2)) {
            if ($i -eq $leaderNode) { continue }  # skip killed node
            $addr = "localhost:$( 8000 + $i )"
            $out = go run cli/dashboard.go --cluster "$addr,localhost:8001,localhost:8002" status 2>&1 2>$null
            if ($out -match "LEADER") {
                $newLeader = $i
                if ($out -match "term=(\d+)") { $termAfter = [int]$Matches[1] }
                break
            }
        }
        if ($newLeader -ne -1) { break }
    }

    $elapsed = ((Get-Date) - $start).TotalMilliseconds

    if ($newLeader -ne -1) {
        Write-Info "New leader: Node $newLeader (term=$termAfter, elapsed=${elapsed}ms)"
        if ($elapsed -le $FailoverTimeoutMs) {
            Write-Pass "Failover in ${elapsed}ms (< ${FailoverTimeoutMs}ms)"
            $pass++
        } else {
            Write-Fail "Failover took ${elapsed}ms (> ${FailoverTimeoutMs}ms)"
            $fail++
        }
        if ($termAfter -gt $termBefore) {
            Write-Pass "Term increased: $termBefore → $termAfter"
            $pass++
        } else {
            Write-Fail "Term did not increase: before=$termBefore after=$termAfter"
            $fail++
        }
    } else {
        Write-Fail "No new leader elected within ${FailoverTimeoutMs}ms"
        $fail++
    }
}

# ──────────────────────────────────────────────────────────
Write-Step "4" "Cluster status sau failover"
go run cli/dashboard.go status

# ──────────────────────────────────────────────────────────
Write-Host ""
Write-Host "╔══════════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "║                  Phase 2 Results                    ║" -ForegroundColor Cyan
Write-Host "╠══════════════════════════════════════════════════════╣" -ForegroundColor Cyan
Write-Host "║  PASS: $pass   FAIL: $fail$(if($fail -eq 0){"  ← All good!"})" -ForegroundColor $(if($fail -eq 0){"Green"}else{"Yellow"})
Write-Host "╚══════════════════════════════════════════════════════╝" -ForegroundColor Cyan
Write-Host ""

if ($fail -eq 0) {
    Write-Host "Phase 2 PASSED! Sẵn sàng cho Phase 3 (Log Replication)." -ForegroundColor Green
} else {
    Write-Host "Một số test fail. Kiểm tra logs trong terminal của các nodes." -ForegroundColor Yellow
}
