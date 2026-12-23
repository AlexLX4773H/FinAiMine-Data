# FinAiMine Data · Windows PowerShell

## Start from the repository root with Docker Desktop in Linux containers mode

```powershell
New-Item -ItemType Directory -Force -Path C:\FinAiMine\delta_warehouse,C:\FinAiMine\config,C:\FinAiMine\notebooks
if (!(Test-Path deploy/casaos/.env)) {
    Copy-Item deploy/casaos/.env.windows.example deploy/casaos/.env
}
# Generate a JOBRUNNER_SECRET_KEY for a new installation. Keep existing secrets on upgrades.
$bytes = New-Object byte[] 48
[System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
[Convert]::ToBase64String($bytes)
# Set JOBRUNNER_USERNAME, JOBRUNNER_PASSWORD (12+ characters), JOBRUNNER_SECRET_KEY and FINAIMINE_PROFILE=auto.
# Local settings use SERVER_HOST=localhost and JOBRUNNER_RETURN_ORIGINS=http://localhost:5173
# LAN example uses SERVER_HOST=192.168.1.10 and JOBRUNNER_RETURN_ORIGINS=http://192.168.1.30:5173
# Use the Data host IP for SERVER_HOST and the browser's UI origin for JOBRUNNER_RETURN_ORIGINS.
Start-Process notepad.exe -ArgumentList deploy/casaos/.env -Wait
docker compose -f deploy/casaos/docker-compose.yml config --quiet
# One-time upgrade to finaimine-data. Finish active jobs and save notebooks first.
# Retire only previous Data groups, preserving volumes and the shared network.
foreach ($oldGroup in 'finaimine','finaimin-data') {
    if (docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml ps -aq) {
        docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml rm --stop --force
        if ($LASTEXITCODE -ne 0) { throw "Could not retire $oldGroup" }
    }
}
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
docker compose -f deploy/casaos/docker-compose.yml ps
docker exec -u app $(docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs) curl -fsS http://localhost:8090/api/health
Start-Process http://localhost:8090
```

## Optional upgrade from an earlier AI deployment on this Docker host

```powershell
# Only for the same installation and user accounts. Stop the old AI container first.
# Import missing watchlists and preferences once after starting Data. Existing values are preserved.
docker volume inspect finaimine-ai_finaimine-ai-state
if ($LASTEXITCODE -ne 0) { throw 'Old AI volume not found' }
$jobs = docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs
if (!$jobs) { throw 'Start Data first' }
docker run --rm --volumes-from $jobs -v finaimine-ai_finaimine-ai-state:/legacy:ro --entrypoint python finaimine-data scripts/import_ui_state.py
```

## Optional destructive reset from the repository root

```powershell
# Back up first. Stop AI on its host and stop any notebooks or jobs using these files.
# Deletes Data volumes including accounts, jobs, tracking requests, preferences and stored configuration.
# Also deletes the Windows template's mounted Delta tables, custom configuration and notebooks.
# Custom bind paths are left alone. Review the paths below and clear custom data separately.
$compose = 'deploy/casaos/docker-compose.yml'
$mounts = (docker compose -f $compose config --format json | ConvertFrom-Json).services.'finaimine-jobs'.volumes
if ($LASTEXITCODE -ne 0 -or !$mounts) { throw 'Check the Compose settings first' }
$binds = @($mounts | Where-Object type -eq bind | ForEach-Object { $_.source.Replace('/', '\') })
$binds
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
