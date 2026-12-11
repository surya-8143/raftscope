# Runs the test suites. All Go tests run with the race detector.
# Usage:
#   .\scripts\test.ps1               # go vet + go test -race ./...
#   .\scripts\test.ps1 -Seeds 1000   # also run the randomized simulator with N seeds
#   .\scripts\test.ps1 -Long         # also run the long linearizability suite
#   .\scripts\test.ps1 -Web          # also typecheck, lint and build the web UI
param(
    [int]$Seeds = 0,
    [switch]$Long,
    [switch]$Web
)
. "$PSScriptRoot\env.ps1"

Push-Location $RepoRoot
try {
    go vet ./...
    if ($LASTEXITCODE -ne 0) { throw 'go vet failed' }

    go test -race ./...
    if ($LASTEXITCODE -ne 0) { throw 'go test failed' }

    if ($Seeds -gt 0) {
        go test -race ./internal/sim -run TestRandomizedSim -count=1 -timeout 60m "-seeds=$Seeds"
        if ($LASTEXITCODE -ne 0) { throw 'randomized simulation failed' }
    }

    if ($Long) {
        go test -race ./test/linearizability -count=1 -timeout 180m -long
        if ($LASTEXITCODE -ne 0) { throw 'linearizability suite failed' }
    }

    if ($Web) {
        foreach ($s in 'typecheck', 'lint', 'build') {
            npm --prefix web run $s
            if ($LASTEXITCODE -ne 0) { throw "web $s failed" }
        }
    }
    Write-Host 'All requested checks passed.'
}
finally {
    Pop-Location
}
