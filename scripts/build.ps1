# Builds the web UI, embeds it, and builds the single raftscope binary into bin/.
# Usage: .\scripts\build.ps1 [-SkipWeb]
param([switch]$SkipWeb)
. "$PSScriptRoot\env.ps1"

Push-Location $RepoRoot
try {
    if (-not $SkipWeb) {
        if (-not (Test-Path web\node_modules)) {
            npm --prefix web ci
            if ($LASTEXITCODE -ne 0) { throw 'npm ci failed' }
        }
        npm --prefix web run build
        if ($LASTEXITCODE -ne 0) { throw 'web build failed' }

        $uiDist = 'internal\gateway\ui\dist'
        if (Test-Path $uiDist) {
            Get-ChildItem $uiDist -Exclude '.gitkeep' | Remove-Item -Recurse -Force
        }
        else {
            New-Item -ItemType Directory -Force $uiDist | Out-Null
        }
        Copy-Item -Recurse web\dist\* $uiDist
    }

    $version = (git describe --tags --always --dirty 2>$null)
    if (-not $version) { $version = 'dev' }
    New-Item -ItemType Directory -Force bin | Out-Null
    go build -ldflags "-X main.version=$version" -o bin\raftscope.exe .\cmd\raftscope
    if ($LASTEXITCODE -ne 0) { throw 'go build failed' }
    Write-Host "Built bin\raftscope.exe ($version)"
}
finally {
    Pop-Location
}
