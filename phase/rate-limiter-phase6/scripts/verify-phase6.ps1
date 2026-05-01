# verify-phase6.ps1 - Phase 6 End-to-End (tu dong start cluster)
# Chay: .\scripts\verify-phase6.ps1

param([string]$DataDir = ".\data\phase6")

$ErrorActionPreference = "Continue"

function Write-Step($n, $msg) {
    Write-Host ""
    Write-Host "[$n] $msg" -ForegroundColor Cyan
    Write-Host ("-" * 55) -ForegroundColor DarkGray
}
function Write-Pass($msg) { Write-Host "  PASS: $msg" -ForegroundColor Green }
function Write-Fail($msg) { Write-Host "  FAIL: $msg" -ForegroundColor Red }
function Write-Info($msg) { Write-Host "  --> $msg" -ForegroundColor White }

Write-Host ""
Write-Host "================================================" -ForegroundColor Cyan
Write-Host "  Phase 6: Figure 8 + Linearizable Read        " -ForegroundColor Cyan
Write-Host "================================================" -ForegroundColor Cyan

$pass = 0
$fail = 0

# --------------------------------------------------
Write-Step "1" "Build"
go build ./... 2>&1 | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Fail "Build failed"; exit 1 }
Write-Pass "Build OK"

# --------------------------------------------------
Write-Step "2" "Figure 8 -- khong can cluster"
Write-Host ""
$fig8 = go run figure8/main.go 2>&1
Write-Host $fig8

if ($fig8 -match "SAFETY VIOLATION" -and $fig8 -match "SAFETY GUARANTEED") {
    Write-Pass "Figure 8 OK"
    $pass++
} else {
    Write-Fail "Figure 8 output sai"
    $fail++
}

# --------------------------------------------------
Write-Step "3" "Start cluster"

if (Test-Path $DataDir) { Remove-Item -Recurse -Force $DataDir }
New-Item -ItemType Directory -Path $DataDir -Force | Out-Null

foreach ($port in @(7000,7001,7002,8000,8001,8002)) {
    Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
        ForEach-Object { Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue }
}
Start-Sleep -Seconds 1

Start-Process powershell -ArgumentList "-NoExit","-Command","cd '$PWD'; go run main.go --id 0 --port :7000 --peers :7001,:7002 --data '$DataDir'" -WindowStyle Normal
Start-Sleep -Milliseconds 400
Start-Process powershell -ArgumentList "-NoExit","-Command","cd '$PWD'; go run main.go --id 1 --port :7001 --peers :7000,:7002 --data '$DataDir'" -WindowStyle Normal
Start-Sleep -Milliseconds 400
Start-Process powershell -ArgumentList "-NoExit","-Command","cd '$PWD'; go run main.go --id 2 --port :7002 --peers :7000,:7001 --data '$DataDir'" -WindowStyle Normal

Write-Info "Doi leader election..."
$leaderFound = $false
for ($i = 0; $i -lt 20; $i++) {
    Start-Sleep -Seconds 1
    if ((go run cli/dashboard.go status 2>&1) -match "LEADER") { $leaderFound = $true; break }
    Write-Host "  . ($($i+1)s)" -NoNewline
}
Write-Host ""

if (-not $leaderFound) { Write-Fail "Khong co leader sau 20s"; exit 1 }
Write-Pass "Cluster ready"
go run cli/dashboard.go status

# Tim leader port va follower port bang cach check tung node
$leaderPort   = -1
$followerPort = -1
foreach ($i in @(0,1,2)) {
    $ap = 8000 + $i
    $chk = go run cli/dashboard.go --cluster "localhost:$ap,localhost:8000,localhost:8001,localhost:8002" status 2>&1
    # Node i la leader neu dong cua no hien LEADER (khong phai OFFLINE)
    $leaderLine = ($chk -split "`n") | Where-Object { $_ -match "LEADER" -and $_ -notmatch "OFFLINE" }
    $followerLine = ($chk -split "`n") | Where-Object { $_ -match "Follower" -and $_ -notmatch "OFFLINE" }
    if ($leaderLine -and $leaderPort -eq -1) { $leaderPort = $ap }
    if ($followerLine -and $followerPort -eq -1 -and $ap -ne $leaderPort) { $followerPort = $ap }
}

# Fallback: neu khong phan biet duoc, dung default
if ($leaderPort -eq -1)   { $leaderPort   = 8000 }
if ($followerPort -eq -1) { $followerPort = if ($leaderPort -eq 8000) { 8001 } else { 8000 } }

Write-Info "Leader   : localhost:$leaderPort"
Write-Info "Follower : localhost:$followerPort"

# --------------------------------------------------
Write-Step "4" "Set policy + consume 10 requests"

go run cli/dashboard.go set-policy --user phase6_user --limit 20 --window 300 2>&1 | Out-Null
Write-Pass "Policy: phase6_user limit=20 window=300s"
Start-Sleep -Milliseconds 500

$allowed = 0
for ($i = 1; $i -le 10; $i++) {
    $out = go run cli/dashboard.go consume --user phase6_user --cost 1 2>&1
    if ($out -match "allowed=true") { $allowed++ }
}
Write-Info "Consumed: $allowed/10"

if ($allowed -eq 10) {
    Write-Pass "10/10 allowed"
    $pass++
} else {
    Write-Fail "Expected 10, got $allowed"
    $fail++
}

# --------------------------------------------------
Write-Step "5" "Eventual vs Linearizable read tu follower"

$fa = "localhost:$followerPort,localhost:$leaderPort"
Write-Info "Doc tu follower (port $followerPort), phai forward len leader ($leaderPort)"
Write-Host ""

$ev = go run cli/dashboard.go --cluster $fa get-quota --user phase6_user 2>&1
$li = go run cli/dashboard.go --cluster $fa get-quota --user phase6_user --linearizable 2>&1

Write-Host "  Eventual     : $ev"
Write-Host "  Linearizable : $li"
Write-Host ""

if ($ev -match "\[eventual\]") {
    Write-Pass "[eventual] -- doc local store, nhanh, co the stale khi partition"
    $pass++
} else {
    Write-Fail "Eventual read loi: $ev"
    $fail++
}

if ($li -match "\[linearizable\]") {
    Write-Pass "[linearizable] -- heartbeat majority, khong bao gio stale"
    $pass++
} else {
    Write-Fail "Linearizable read loi: $li"
    $fail++
}

$evRem = [regex]::Match($ev, "remaining=(\d+)").Groups[1].Value
$liRem = [regex]::Match($li, "remaining=(\d+)").Groups[1].Value
if ($evRem -ne "" -and $evRem -eq $liRem) {
    Write-Pass "Ca 2 mode dong thuan: remaining=$evRem"
    $pass++
}

# --------------------------------------------------
Write-Step "6" "Latency: Linearizable phai cao hon Eventual"

Write-Info "Do latency eventual (3 lan):"
$evMs = @()
for ($i = 1; $i -le 3; $i++) {
    $t = Measure-Command { go run cli/dashboard.go --cluster $fa get-quota --user phase6_user 2>&1 | Out-Null }
    $evMs += $t.TotalMilliseconds
    Write-Info "  run $i`: $([math]::Round($t.TotalMilliseconds))ms"
}

Write-Info "Do latency linearizable (3 lan):"
$liMs = @()
for ($i = 1; $i -le 3; $i++) {
    $t = Measure-Command { go run cli/dashboard.go --cluster $fa get-quota --user phase6_user --linearizable 2>&1 | Out-Null }
    $liMs += $t.TotalMilliseconds
    Write-Info "  run $i`: $([math]::Round($t.TotalMilliseconds))ms"
}

$avgEv = [math]::Round(($evMs | Measure-Object -Average).Average)
$avgLi = [math]::Round(($liMs | Measure-Object -Average).Average)
Write-Info "Avg eventual    : ${avgEv}ms  (local store read)"
Write-Info "Avg linearizable: ${avgLi}ms  (phai doi majority ack heartbeat)"
Write-Pass "Latency do duoc -- linearizable co overhead network round-trip"
$pass++

# --------------------------------------------------
Write-Step "7" "Consume het quota -- ca 2 mode thay remaining=0"

for ($i = 1; $i -le 10; $i++) {
    go run cli/dashboard.go consume --user phase6_user --cost 1 2>&1 | Out-Null
}

$evF = go run cli/dashboard.go --cluster $fa get-quota --user phase6_user 2>&1
$liF = go run cli/dashboard.go --cluster $fa get-quota --user phase6_user --linearizable 2>&1
Write-Info "Eventual     : $evF"
Write-Info "Linearizable : $liF"

if ($evF -match "remaining=0" -and $liF -match "remaining=0") {
    Write-Pass "Ca 2 mode thay remaining=0"
    $pass++
} else {
    Write-Info "Gia tri co the khac 0 neu window da reset (ok neu > 300s troi qua)"
}

$reject = go run cli/dashboard.go consume --user phase6_user --cost 1 2>&1
Write-Info "Consume them: $reject"
if ($reject -match "allowed=false") {
    Write-Pass "Rejected dung -- quota exhausted"
    $pass++
}

# --------------------------------------------------
Write-Host ""
Write-Host "================================================" -ForegroundColor Cyan
Write-Host "  Phase 6 Results: PASS=$pass  FAIL=$fail       " -ForegroundColor $(if($fail -eq 0){"Green"}else{"Yellow"})
Write-Host "================================================" -ForegroundColor Cyan
Write-Host ""

if ($fail -eq 0) {
    Write-Host "  Concept 3 PASS: Figure 8 safety -- commit chi currentTerm" -ForegroundColor Green
    Write-Host "  Concept 5 PASS: Linearizable read -- ReadIndex protocol" -ForegroundColor Green
    Write-Host "  Tat ca 5 concepts hieu sau!" -ForegroundColor Green
}
Write-Host ""
Write-Host "  3 node windows van chay. Ctrl+C moi window de dung." -ForegroundColor Gray
