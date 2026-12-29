param(
    [ValidateSet("arm64", "armv7")]
    [string]$Arch = "arm64",
    [switch]$SkipBuild
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$Dist = Join-Path $Root "dist"
$Stage = Join-Path $Dist "stage-$Arch"

$Target = switch ($Arch) {
    "arm64" { "aarch64-unknown-linux-musl" }
    "armv7" { "armv7-unknown-linux-musleabihf" }
}

if (-not $SkipBuild) {
    Push-Location $Root
    try {
        cargo build --release --target $Target
        if ($LASTEXITCODE -ne 0) { throw "cargo build failed for $Target" }
    } finally {
        Pop-Location
    }
}

$Bin = Join-Path $Root "target\$Target\release\vban-receiver"
if (-not (Test-Path $Bin)) {
    throw "Binary not found: $Bin"
}

if (Test-Path $Stage) { Remove-Item -Recurse -Force $Stage }
New-Item -ItemType Directory -Force -Path $Stage | Out-Null

$Manifest = Get-Content (Join-Path $Root "plugin.json") -Raw | ConvertFrom-Json
$Manifest.arch = $Arch
$Manifest | ConvertTo-Json -Depth 12 | Set-Content (Join-Path $Stage "plugin.json") -Encoding UTF8

Copy-Item $Bin (Join-Path $Stage "vban-receiver") -Force
Copy-Item (Join-Path $Root "icon.svg") (Join-Path $Stage "icon.svg") -Force

$ZipPath = Join-Path $Dist "jarvis-plugin-$Arch.zip"
if (Test-Path $ZipPath) { Remove-Item -Force $ZipPath }
Compress-Archive -Path (Join-Path $Stage "*") -DestinationPath $ZipPath -Force
Remove-Item -Recurse -Force $Stage

# Update SHA256SUMS for all existing archives in dist/
$SumsPath = Join-Path $Dist "SHA256SUMS"
$Lines = Get-ChildItem -Path $Dist -Filter "jarvis-plugin*.zip" | Sort-Object Name | ForEach-Object {
    $hash = (Get-FileHash -Path $_.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
    "$hash  $($_.Name)"
}
Set-Content -Path $SumsPath -Value $Lines -Encoding ASCII

Write-Output "Packaged: $ZipPath"
Write-Output "Updated:  $SumsPath"
