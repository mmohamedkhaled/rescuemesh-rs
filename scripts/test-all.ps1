# The tests that run on Windows, in one command (the work plan's "tests on both sides").
#
#   powershell -ExecutionPolicy Bypass -File scripts\test-all.ps1
#
# Runs, in order, and prints a PASS/FAIL line for each:
#   rust-tests     cargo test --release --all-targets, one test at a time (as CI on Linux)
#   build          cargo build --release --bins
#   gossip-sweep   student 2's sweep reproduces docs\gossip-measurements\sweep.csv (it runs on virtual
#                  time with fixed seeds, so it must be identical on every machine)
#   examples       the offline-peer and conflicting-claims examples run to the end
# Logs go to results\test-all-windows\<date-time>\. Exit status 1 if a step failed.
# Needs Rust (rustup, the MSVC or GNU toolchain) and git. The bash scripts (demo, campaign) need Linux.

$ErrorActionPreference = "Continue"
Set-Location (Join-Path $PSScriptRoot "..")
$out = Join-Path "results\test-all-windows" (Get-Date -Format "yyyyMMdd-HHmmss")
New-Item -ItemType Directory -Force -Path $out | Out-Null
$summary = Join-Path $out "summary.txt"
$env:CARGO_TERM_COLOR = "never"

$steps = @(
    @{ Name = "rust-tests";   Cmd = { cargo test --locked --release --all-targets -- --test-threads=1 } },
    @{ Name = "build";        Cmd = { cargo build --locked --release --bins } },
    @{ Name = "gossip-sweep"; Cmd = {
        cargo run --locked --release --example gossip_sweep -- (Join-Path $out "sweep.csv")
        if ($LASTEXITCODE -ne 0) { return }
        # Compare line by line, so that line endings do not matter.
        $mine = Get-Content (Join-Path $out "sweep.csv")
        $ref = Get-Content "docs\gossip-measurements\sweep.csv"
        if (Compare-Object $mine $ref) { Write-Output "differs from docs\gossip-measurements\sweep.csv"; $global:LASTEXITCODE = 1 }
        else { Write-Output "identical to docs\gossip-measurements\sweep.csv"; $global:LASTEXITCODE = 0 }
    } },
    @{ Name = "examples";     Cmd = {
        cargo run --locked --release --example offline_peer
        if ($LASTEXITCODE -ne 0) { return }
        cargo run --locked --release --example conflicting_claims
    } }
)

"test-all on Windows, started $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), git $(git describe --always --dirty)" | Out-File $summary
$failed = 0
foreach ($s in $steps) {
    $log = Join-Path $out "$($s.Name).log"
    Write-Host "[$(Get-Date -Format HH:mm:ss)] $($s.Name)"
    $start = Get-Date
    $global:LASTEXITCODE = 0
    & $s.Cmd *>&1 | Out-File $log
    $rc = $LASTEXITCODE
    $took = [int]((Get-Date) - $start).TotalSeconds
    if ($rc -eq 0) { $result = "PASS" } else { $result = "FAIL"; $failed++ }
    $line = "{0,-14} {1,-5} {2,6}s" -f $s.Name, $result, $took
    Write-Host "  $line"
    $line | Out-File $summary -Append
}
"finished $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss'): $failed failed. Logs: $out" | Out-File $summary -Append
Get-Content $summary
if ($failed -gt 0) { exit 1 } else { exit 0 }
