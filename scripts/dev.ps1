# Development loop: runs the local cluster (gateway + 5 nodes) and the Vite
# dev server side by side. The Vite server proxies /api and /ws to :8080.
# Usage: .\scripts\dev.ps1 [-Nodes 5]
param([int]$Nodes = 5)
. "$PSScriptRoot\env.ps1"

Push-Location $RepoRoot
try {
    if (-not (Test-Path web\node_modules)) {
        npm --prefix web ci
        if ($LASTEXITCODE -ne 0) { throw 'npm ci failed' }
    }
    # Build first and run the binary directly: killing `go run` on Windows
    # would leave its child process running.
    New-Item -ItemType Directory -Force bin | Out-Null
    go build -o bin\raftscope.exe .\cmd\raftscope
    if ($LASTEXITCODE -ne 0) { throw 'go build failed' }
    $cluster = Start-Process -PassThru -NoNewWindow bin\raftscope.exe -ArgumentList @('cluster', '--nodes', "$Nodes")
    try {
        npm --prefix web run dev
    }
    finally {
        if ($cluster -and -not $cluster.HasExited) {
            # /T takes the node processes too: Windows does not end a
            # child when its parent is killed.
            taskkill /PID $cluster.Id /T /F | Out-Null
        }
    }
}
finally {
    Pop-Location
}
