<#
.SYNOPSIS
Build hub-edge, the Engine-facing Go half of the hub (edge/README.md).

.DESCRIPTION
Without parameters, builds for this machine into edge\hub-edge.exe (edge/hub-edge on
Linux and macOS), where `hub run` finds it by itself.

-Os and -Arch cross-compile into edge\hub-edge-<os>-<arch>[.exe]. Copy that file to the
target machine as <repo>/bin/hub-edge (hub-edge.exe on Windows), or set [edge] binary in
its config.toml.

Builds are pure Go with CGO_ENABLED=0: static binaries, no C toolchain needed. The edge
needs Go 1.26 (an older go, 1.21 or newer, downloads that toolchain by itself with the
default GOTOOLCHAIN=auto). edge/go.mod takes enginedj-eaas from
github.com/lesleyxyz/enginedj-eaas (go downloads it); point its replace directive at a local
checkout (e.g. ../../rea-enginedj-eaas) to build against that instead.

.PARAMETER Os
Target GOOS, for example linux or windows. Default: this machine.

.PARAMETER Arch
Target GOARCH, for example arm64 or amd64. Default: this machine.

.PARAMETER Out
Where to write the binary instead of the default.

.PARAMETER Test
Run go vet and go test (for this machine) before building. The tests listen on
127.0.0.1 only and send no discovery broadcasts.

.EXAMPLE
pwsh scripts/build-edge.ps1
Builds edge\hub-edge.exe for this machine.

.EXAMPLE
pwsh scripts/build-edge.ps1 -Os linux -Arch arm64
Raspberry Pi 4/5 with a 64-bit OS: edge\hub-edge-linux-arm64.

.EXAMPLE
pwsh scripts/build-edge.ps1 -Os linux -Arch amd64
x86-64 Linux (mini PC, NAS): edge\hub-edge-linux-amd64.

.EXAMPLE
powershell -ExecutionPolicy Bypass -File scripts\build-edge.ps1 -Os windows -Arch amd64
Windows PowerShell 5.1, where running scripts may need -ExecutionPolicy Bypass.
#>
[CmdletBinding()]
param(
    [string]$Os = "",
    [string]$Arch = "",
    [string]$Out = "",
    [switch]$Test
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Fail([string]$Message) {
    [Console]::Error.WriteLine("error: $Message")
    exit 1
}

function Invoke-Go {
    # go with the given arguments; any non-zero exit code stops the script.
    & go @args
    if ($LASTEXITCODE -ne 0) {
        Fail "go $($args -join ' ') failed (exit code $LASTEXITCODE)"
    }
}

if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
    Fail "go is not on PATH (install Go 1.26 from https://go.dev/dl/)"
}

$RepoRoot = Split-Path -Parent $PSScriptRoot
$EdgeDir = Join-Path $RepoRoot "edge"
$GoMod = Join-Path $EdgeDir "go.mod"
if (-not (Test-Path -LiteralPath $GoMod -PathType Leaf)) {
    Fail "$GoMod not found"
}

# When the replace directive points at a local checkout, a missing one is the most likely
# failure: say so before go does. A module path (github.com/...) is downloaded by go.
$replace = Select-String -LiteralPath $GoMod -Pattern '^replace\s+enginedj-eaas\s+=>\s+(\S+)' |
    Select-Object -First 1
if ($replace -and $replace.Matches[0].Groups[1].Value -match '^(\.|/|\\|[A-Za-z]:)') {
    $libPath = $replace.Matches[0].Groups[1].Value
    if ([System.IO.Path]::IsPathRooted($libPath)) {
        $libDir = $libPath
    } else {
        $libDir = [System.IO.Path]::GetFullPath((Join-Path $EdgeDir $libPath))
    }
    if (-not (Test-Path -LiteralPath (Join-Path $libDir "go.mod") -PathType Leaf)) {
        Fail ("enginedj-eaas not found at $libDir (edge/go.mod: replace enginedj-eaas => " +
            "$libPath); check it out next to this repository")
    }
}

if ($Out) {
    # go build runs inside edge\, so a relative -Out is made absolute first.
    if (-not [System.IO.Path]::IsPathRooted($Out)) {
        $Out = Join-Path (Get-Location).Path $Out
    }
    $Out = [System.IO.Path]::GetFullPath($Out)
}

$saved = @{}
foreach ($name in @("CGO_ENABLED", "GOOS", "GOARCH")) {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name, "Process")
}

Push-Location -LiteralPath $EdgeDir
try {
    $hostOs = "$(& go env GOHOSTOS)".Trim()
    $hostArch = "$(& go env GOHOSTARCH)".Trim()
    if (-not $hostOs -or -not $hostArch) {
        Fail "go env GOHOSTOS/GOHOSTARCH failed"
    }
    $goos = $hostOs
    if ($Os) { $goos = $Os }
    $goarch = $hostArch
    if ($Arch) { $goarch = $Arch }
    $exe = ""
    if ($goos -eq "windows") { $exe = ".exe" }
    $cross = ($goos -ne $hostOs) -or ($goarch -ne $hostArch)

    if (-not $Out) {
        if ($cross) {
            $Out = Join-Path $EdgeDir "hub-edge-$goos-$goarch$exe"
        } else {
            $Out = Join-Path $EdgeDir "hub-edge$exe"
        }
    }
    $outDir = Split-Path -Parent $Out
    if (-not (Test-Path -LiteralPath $outDir -PathType Container)) {
        New-Item -ItemType Directory -Path $outDir -Force | Out-Null
    }

    Write-Output "$(& go version) -> $goos/$goarch"

    if ($Test) {
        Write-Output "go vet ./..."
        Invoke-Go vet ./...
        Write-Output "go test ./..."
        Invoke-Go test ./...
    }

    $env:CGO_ENABLED = "0"
    $env:GOOS = $goos
    $env:GOARCH = $goarch
    Invoke-Go build -trimpath "-ldflags=-s -w" -o $Out ./cmd/hub-edge

    Write-Output "built $Out"
    if ($cross) {
        Write-Output ("copy it to the $goos/$goarch machine as <repo>/bin/hub-edge$exe, " +
            "or set [edge] binary there")
    }
} finally {
    foreach ($name in $saved.Keys) {
        [Environment]::SetEnvironmentVariable($name, $saved[$name], "Process")
    }
    Pop-Location
}
