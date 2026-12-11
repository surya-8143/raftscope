# Shared environment setup, dot-sourced by the other scripts.
# Makes sure Go and Go-installed tools are on PATH in the current shell.
$ErrorActionPreference = 'Stop'

$goBin = 'C:\Program Files\Go\bin'
$userGoBin = Join-Path $env:USERPROFILE 'go\bin'
foreach ($p in @($goBin, $userGoBin)) {
    if ((Test-Path $p) -and -not ($env:Path -split ';' -contains $p)) {
        $env:Path = "$p;$env:Path"
    }
}

$RepoRoot = Split-Path -Parent $PSScriptRoot
