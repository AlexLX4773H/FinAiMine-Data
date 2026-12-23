# Run from the Data repository before starting the new stack. Copy existing JSON,
# history and checkpoints without touching the source volume or merging two stores.
[CmdletBinding()]
param(
    [string]$Destination = 'C:\FinAiMine\config',
    [string]$Volume = 'finaimine_finaimine-config'
)
$ErrorActionPreference = 'Stop'
docker volume inspect $Volume --format '{{.Name}}'
if ($LASTEXITCODE -ne 0) { throw "Missing Docker volume $Volume" }
$directory = New-Item -Path $Destination -ItemType Directory -Force
if (Get-ChildItem -LiteralPath $directory.FullName -Force) {
    throw "Refusing to overwrite a populated folder at $Destination"
}
$mount = "type=bind,source=$($directory.FullName),target=/export"
docker run --rm --network none --mount "type=volume,source=$Volume,target=/legacy,readonly" --mount $mount --entrypoint sh finaimine-data -ec 'test -f /legacy/universe.json && cp -R /legacy/. /export/ && diff -qr /legacy /export'
if ($LASTEXITCODE -ne 0) { throw 'Config copy or comparison failed. Keep using the original volume.' }
Write-Output "Verified configuration in $Destination"
