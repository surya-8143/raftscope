# Regenerates Go code from the .proto files under proto/ into gen/.
# Usage: .\scripts\gen.ps1
. "$PSScriptRoot\env.ps1"

Push-Location $RepoRoot
try {
    foreach ($tool in 'buf', 'protoc-gen-go', 'protoc-gen-go-grpc') {
        if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
            throw "$tool not found. Run: go install github.com/bufbuild/buf/cmd/buf@latest google.golang.org/protobuf/cmd/protoc-gen-go@latest google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest"
        }
    }
    if (-not (Get-ChildItem -Recurse -Filter *.proto proto -ErrorAction SilentlyContinue)) {
        Write-Host 'No .proto files yet; nothing to generate.'
        return
    }
    buf lint
    if ($LASTEXITCODE -ne 0) { throw 'buf lint failed' }
    buf generate
    if ($LASTEXITCODE -ne 0) { throw 'buf generate failed' }
    Write-Host 'Generated code written to gen/.'
}
finally {
    Pop-Location
}
