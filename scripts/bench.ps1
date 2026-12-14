# Runs the benchmark matrix of docs/BENCHMARKS.md: every node configuration
# on every workload, -Runs times each, each run on a fresh local 5-node
# cluster. The loops are interleaved (round, then workload, then
# configuration) so that a change in the machine's state during the
# matrix, such as the disk switching to slower fsyncs, hits every
# configuration alike. Raw results go to bench-results\<config>\<workload>-<run>.json;
# the medians are printed as a Markdown table and saved to
# bench-results\summary.md.
# Usage:
#   .\scripts\bench.ps1                       # 3 runs of 15 s each
#   .\scripts\bench.ps1 -Runs 5 -Duration 30s
#   .\scripts\bench.ps1 -Summarize            # only redo the table
param(
    [int]$Runs = 3,
    [string]$Duration = '15s',
    [string]$Out = 'bench-results',
    [switch]$Summarize
)
. "$PSScriptRoot\env.ps1"

# Each step adds one optimization to the previous one; the last row takes
# group commit away from the final configuration to show what it buys.
$configs = [ordered]@{
    'baseline'        = '--max-inflight=1 --batch-proposals=false --sync-commit=true'
    'batching'        = '--max-inflight=1 --sync-commit=true'
    'pipelining'      = '--sync-commit=true'
    'lazy-commit'     = ''
    'no-group-commit' = '--inputs-per-ready=1'
}
$workloads = [ordered]@{
    'c16-r50'  = @('--clients', '16', '--read-ratio', '0.5')
    'c64-r50'  = @('--clients', '64', '--read-ratio', '0.5')
    'c64-w100' = @('--clients', '64', '--read-ratio', '0')
}

function Get-Median([double[]]$xs) {
    $s = $xs | Sort-Object
    $n = $s.Count
    if ($n -eq 0) { return [double]::NaN }
    if ($n % 2) { return $s[[int](($n - 1) / 2)] }
    return ($s[$n / 2 - 1] + $s[$n / 2]) / 2
}

Push-Location $RepoRoot
try {
    if (-not $Summarize) {
        go build -o bin\raftscope.exe .\cmd\raftscope
        if ($LASTEXITCODE -ne 0) { throw 'go build failed' }
        foreach ($c in $configs.Keys) {
            New-Item -ItemType Directory -Force (Join-Path $Out $c) | Out-Null
        }
        for ($i = 1; $i -le $Runs; $i++) {
            foreach ($w in $workloads.Keys) {
                foreach ($c in $configs.Keys) {
                    $json = Join-Path $Out "$c\$w-$i.json"
                    Write-Host "== round $i $w $c"
                    & bin\raftscope.exe bench --local 5 --duration $Duration @($workloads[$w]) `
                        "--node-args=$($configs[$c])" --label "$c $w" --json $json 2>$null |
                        Select-String 'ops/s'
                    if ($LASTEXITCODE -ne 0) { throw "bench $c $w failed" }
                }
            }
        }
    }

    # A run belongs to a disk regime only if the fsync probes before and
    # after it agree: both under 1 ms (fast) or both at least 1 ms (slow).
    # Runs during which the disk changed speed are counted, not summarized.
    $regimes = [ordered]@{ fast = 'fsync under 1 ms'; slow = 'fsync 1 ms or more' }
    $lines = @()
    foreach ($g in $regimes.Keys) {
        $lines += ''
        $lines += "### $($regimes[$g])"
        $lines += ''
        $lines += '| Workload | Configuration | Throughput (ops/s) | Range | p50 (ms) | p99 (ms) | Write p50 (ms) | Write p99 (ms) | Runs | Mixed |'
        $lines += '|---|---|---:|---:|---:|---:|---:|---:|---:|---:|'
        foreach ($w in $workloads.Keys) {
            foreach ($c in $configs.Keys) {
                $all = @(Get-ChildItem (Join-Path $Out "$c\$w-*.json") -ErrorAction SilentlyContinue |
                    ForEach-Object { Get-Content $_ -Raw | ConvertFrom-Json } |
                    Where-Object { $_.fsync_before })
                $fast = @($all | Where-Object { $_.fsync_before.p50_ms -lt 1 -and $_.fsync_after.p50_ms -lt 1 })
                $slow = @($all | Where-Object { $_.fsync_before.p50_ms -ge 1 -and $_.fsync_after.p50_ms -ge 1 })
                $mixed = $all.Count - $fast.Count - $slow.Count
                $reps = if ($g -eq 'fast') { $fast } else { $slow }
                if ($reps.Count -eq 0) {
                    $lines += '| {0} | {1} | | | | | | | 0 | {2} |' -f $w, $c, $mixed
                    continue
                }
                $rs = @($reps | ForEach-Object { $_.result })
                $tps = @($rs | ForEach-Object { $_.ops_per_s } | Sort-Object)
                $tp = Get-Median ($rs | ForEach-Object { $_.ops_per_s })
                $p50 = Get-Median ($rs | ForEach-Object { $_.latency.p50_ms })
                $p99 = Get-Median ($rs | ForEach-Object { $_.latency.p99_ms })
                $w50 = Get-Median ($rs | ForEach-Object { $_.write_latency.p50_ms })
                $w99 = Get-Median ($rs | ForEach-Object { $_.write_latency.p99_ms })
                $range = '{0:N0} to {1:N0}' -f $tps[0], $tps[-1]
                $lines += '| {0} | {1} | {2:N0} | {3} | {4:N2} | {5:N2} | {6:N2} | {7:N2} | {8} | {9} |' -f $w, $c, $tp, $range, $p50, $p99, $w50, $w99, $rs.Count, $mixed
            }
        }
    }
    $lines | Set-Content (Join-Path $Out 'summary.md')
    $lines
}
finally {
    Pop-Location
}
