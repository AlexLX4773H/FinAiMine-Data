# finaimine-data - Windows PowerShell

## Configure Docker Desktop for Linux containers - run from FinAiMine-Data

```powershell
New-Item -ItemType Directory -Force -Path C:\FinAiMine\delta_warehouse,C:\FinAiMine\config,C:\FinAiMine\notebooks
if (!(Test-Path deploy/casaos/.env)) {
    # Generate the signing key once. Keep the current key and paths on upgrades.
    $bytes = New-Object byte[] 48
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $key = [Convert]::ToBase64String($bytes)
    $template = Get-Content deploy/casaos/.env.windows.example -Raw -Encoding UTF8
    $settings = $template.Replace('JOBRUNNER_SECRET_KEY=', "JOBRUNNER_SECRET_KEY=$key")
    [IO.File]::WriteAllText((Join-Path $PWD 'deploy/casaos/.env'), $settings)
}
# Set JOBRUNNER_USERNAME, JOBRUNNER_PASSWORD (12+ characters) and FINAIMINE_PROFILE=auto.
# Local settings use SERVER_HOST=localhost and JOBRUNNER_RETURN_ORIGINS=http://localhost:5173
# LAN example uses SERVER_HOST=192.168.1.10 and JOBRUNNER_RETURN_ORIGINS=http://192.168.1.30:5173
# For both UI addresses use JOBRUNNER_RETURN_ORIGINS=http://localhost:5173,http://192.168.1.30:5173
# Set FINAIMINE_CONFIG_DIR=C:/FinAiMine/config on Data and AI when on the same host.
# Assistant uses ASSISTANT_API_URL=http://host.docker.internal:8000 or http://192.168.1.20:8000 on LAN.
# Optional for a trusted LAN proxy only, set FORWARDED_ALLOW_IPS to the UI proxy source IP.
Start-Process notepad.exe -ArgumentList deploy/casaos/.env -Wait
docker compose -f deploy/casaos/docker-compose.yml config --quiet
```

## One-time migration for existing Docker config volumes only

```powershell
# Skip if already using a shared config folder or starting fresh.
# Finish active jobs and save notebooks first. Keep the original volume as a backup.
docker compose -f deploy/casaos/docker-compose.yml stop finaimine-jobs
if ($LASTEXITCODE -ne 0) { throw 'Stop Data jobs before copying' }
.\scripts\Export-SharedConfig.ps1 -Destination C:\FinAiMine\config
# The script checks the copy and refuses to overwrite a populated destination.
# Confirm FINAIMINE_CONFIG_DIR=C:/FinAiMine/config in both .env files before restarting.
```

## Upgrade an older Docker Desktop group once

```powershell
# One-time upgrade to finaimine-data. Finish active jobs and save notebooks first.
# Retire only previous Data groups, preserving volumes and the shared network.
foreach ($oldGroup in 'finaimine','finaimin-data') {
    if (docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml ps -aq) {
        docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml rm --stop --force
        if ($LASTEXITCODE -ne 0) { throw "Could not retire $oldGroup" }
    }
}
```

## Start or update finaimine-data

```powershell
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
docker compose -f deploy/casaos/docker-compose.yml ps
docker exec -u app $(docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs) curl -fsS http://localhost:8090/api/health
Start-Process http://localhost:8090
Start-Process http://localhost:8090/users
# Run the full pipeline in Jobs to populate a fresh warehouse.
Start-Process http://localhost:8090/wiki
Start-Process http://localhost:8090/workspace-assistant
# Contributors and admins can enable requests for the next matching ingestion run.
# For mutual funds supply the corresponding AMFI scheme code.
# Click a column heading to sort. Tick rows or Shift-click a range, then use Enable all, On hold or Reject all.
# First startup migrates existing requests to operations.tracking_requests in the Delta warehouse.
# Back up the warehouse and Data state volume together. The private request ID key lives in jobrunner.db.
Start-Process http://localhost:8090/tracking-requests
```

## Optional upgrade from an earlier AI deployment on this Docker host

```powershell
# Use only with the same user accounts. Stop the old AI container before copying its settings.
$oldAI = docker ps -q --filter 'label=com.docker.compose.project=finaimine-ai' --filter 'label=com.docker.compose.service=finaimine-ai'
if ($oldAI) { docker stop $oldAI }
if ($LASTEXITCODE -ne 0) { throw 'Stop AI before importing preferences' }
# Import missing watchlists and preferences once after starting Data. Existing values are preserved.
docker volume inspect finaimine-ai_finaimine-ai-state
if ($LASTEXITCODE -ne 0) { throw 'Old AI volume not found' }
$jobs = docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs
if (!$jobs) { throw 'Start Data first' }
docker run --rm --volumes-from $jobs -v finaimine-ai_finaimine-ai-state:/legacy:ro --entrypoint python finaimine-data scripts/import_ui_state.py
# Restart AI using the startup commands in FinAiMine-AI.
```

## Optional destructive reset from the repository root

```powershell
# Back up first. Finish jobs and save notebooks. Bring down any shared AI stack before Data.
# Run the group upgrade above first if the old containers still exist.
# This keeps deploy/casaos/.env, including the bootstrap admin login.
# Deletes Data volumes including accounts, jobs, tracking requests, preferences and stored configuration.
# Also deletes the Windows template's mounted Delta tables, custom configuration and notebooks.
# Custom bind paths are left alone. Review the paths below and clear custom data separately.
$compose = 'deploy/casaos/docker-compose.yml'
$mounts = (docker compose -f $compose config --format json | ConvertFrom-Json).services.'finaimine-jobs'.volumes
if ($LASTEXITCODE -ne 0 -or !$mounts) { throw 'Check the Compose settings first' }
$binds = @($mounts | Where-Object type -eq bind | ForEach-Object { $_.source.Replace('/', '\') })
$mounts | Format-Table type,source,target
if ((Read-Host 'Type RESET to delete Data storage') -eq 'RESET') {
    docker compose -f $compose down --volumes --remove-orphans
    if ($LASTEXITCODE -ne 0) { throw 'Stop services using Data storage before resetting' }
    foreach ($folder in 'C:\FinAiMine\delta_warehouse','C:\FinAiMine\config','C:\FinAiMine\notebooks') {
        if ($folder -in $binds -and (Test-Path -LiteralPath $folder)) {
            Remove-Item -LiteralPath $folder -Recurse -Force -ErrorAction Stop
            New-Item -ItemType Directory -Path $folder
        }
    }
    docker compose -f $compose up -d --build --wait
}
```
