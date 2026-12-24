# FinAiMine-Data

The data engine behind FinAiMine, a self-hosted research platform for Indian stocks and mutual funds.

It collects end-of-day market data, cleans it, works out indicators and news sentiment, trains a simple return model, and stores everything as Delta Lake tables on your own machine. A web workspace lets you run and schedule the jobs, browse the tables, write SQL, open notebooks and manage who can sign in.

You can run this repository on its own. The other two add to it:

| Repository | What it adds | Default port |
|---|---|---|
| **FinAiMine-Data** (this one) | Data collection, the warehouse, the job workspace and all user accounts | 8090 |
| [FinAiMine-UI](https://github.com/AlexLX4773H/FinAiMine-UI) | The dashboard for charts, screening, news and watchlists | 5173 |
| [FinAiMine-AI](https://github.com/AlexLX4773H/FinAiMine-AI) | A chat assistant that answers from your warehouse, using a local model | 8000 |

All three can share one machine or run on separate machines in the same LAN.

**Contents:** [How the data flows](#how-the-data-flows) · [The workspace](#the-workspace) · [Before you start](#before-you-start) · [Windows](#deploy-on-windows) · [Linux](#deploy-on-linux) · [CasaOS](#deploy-on-casaos) · [First run](#first-run) · [Settings](#settings) · [Update](#update) · [Clean reset](#clean-reset)

## How the data flows

```mermaid
flowchart LR
    S["Yahoo Finance<br>NSE Bhavcopy<br>AMFI NAVs<br>News feeds"] --> B["Bronze<br>raw rows"]
    B --> V["Silver<br>cleaned and typed"]
    V --> G["Gold<br>features and predictions"]
    G --> W["Workspace :8090"]
    G --> U["FinAiMine-UI"]
    G --> A["FinAiMine-AI"]
```

| Layer | What it holds |
|---|---|
| **Bronze** | Rows as they arrive: daily prices and corporate actions, NSE trade and delivery figures, news, company fundamentals and fund NAVs |
| **Silver** | The same data with types fixed, duplicates removed, daily returns added and news scored for sentiment |
| **Gold** | Per-stock features such as moving averages, RSI, MACD, volatility and delivery spikes, plus daily sentiment, a portfolio summary and model predictions |
| **Operations** | Requests from users to track more stocks, ETFs or funds |

A new install tracks 51 large Indian stocks based on the Nifty 50, the Nifty 50 index and eight mutual funds. You can change that list on the Config page, or approve requests that people send from the dashboard.

Every source in the diagram works without an API key. Keys for NewsAPI and Financial Modeling Prep are optional extras.

Some choices worth knowing:

- **Prices are end of day.** Nothing here is a live tick.
- **Missing data stays missing.** Gaps are never filled with zeros, and a data quality job flags zero-filled values.
- **The model is measured honestly.** It predicts the next session's return and is always stored next to a zero-return baseline, so you can see whether it beats doing nothing.

This is a research tool, not financial advice.

## The workspace

| Page | What it is for |
|---|---|
| **Jobs, Runs, Schedules** | Run ingestion, transforms, training, backups and maintenance by hand or on a timetable, with live logs |
| **Pipelines** | Chain jobs and notebooks into one run |
| **Tables, SQL editor** | Browse table schemas and rows, and run read-only SQL |
| **Notebooks** | JupyterLab with Spark ready to use |
| **Config** | Choose what to collect and how far back, with version history |
| **Tracking requests** | Enable, hold or reject instruments people have asked for |
| **Wiki** | Where each table comes from, and which jobs read or write it |
| **Assistant** | Ask questions about the Wiki (needs FinAiMine-AI) |
| **Users** | Create accounts and set roles |

Each role includes everything the one before it can do:

| Role | Can do |
|---|---|
| **Viewer** | Use the dashboard, save preferences and watchlists, search and request tracking, and use the dashboard assistant (no workspace, JupyterLab or API tokens; predictions off by default) |
| **Reader** | View every page except Users, run read-only SQL and see predictions |
| **Writer** | Run and cancel jobs, pipelines and notebooks |
| **Contributor** | Edit config, schedules, pipelines and notebooks, open JupyterLab and review tracking requests |
| **Admin** | Manage users |

## Before you start

You need Git and Docker with Compose v2 (`docker compose version` should print a version). The first build downloads Java, Spark and the Python packages, so it needs an internet connection and some patience.

The stack runs five containers from one image: a Spark master, a Spark worker, the Spark history server, the workspace and JupyterLab. The ready-made sizes were written for a 12 GB server and a 32 GB laptop. For anything else, use `FINAIMINE_PROFILE=auto`.

> [!WARNING]
> These services use plain HTTP and are meant for a home or office network. Don't forward their ports to the internet.

If you want the whole platform, deploy in this order: Data, then AI, then UI.

## Deploy on Windows

Use Docker Desktop with Linux containers. Under **Settings → Resources**, give it enough memory first. Its default can be too small for Spark. If you don't see memory sliders there, set the limit in `.wslconfig` instead.

Run these in PowerShell:

```powershell
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git
cd FinAiMine-Data

# Folders you can open in Explorer
New-Item -ItemType Directory -Force -Path C:\FinAiMine\delta_warehouse,C:\FinAiMine\config,C:\FinAiMine\notebooks

# Create the settings file once, with a random signing key
if (!(Test-Path deploy/casaos/.env)) {
    $bytes = New-Object byte[] 48
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $key = [Convert]::ToBase64String($bytes)
    $template = Get-Content deploy/casaos/.env.windows.example -Raw -Encoding UTF8
    $settings = $template.Replace('JOBRUNNER_SECRET_KEY=', "JOBRUNNER_SECRET_KEY=$key").
        Replace('FINAIMINE_PROFILE=laptop-32g', 'FINAIMINE_PROFILE=auto').
        Replace('JOBRUNNER_RETURN_ORIGINS=', 'JOBRUNNER_RETURN_ORIGINS=http://localhost:5173')
    [IO.File]::WriteAllText((Join-Path $PWD 'deploy/casaos/.env'), $settings)
}

# Set JOBRUNNER_PASSWORD (12 or more characters), then save and close Notepad.
# To open it from other devices, also set SERVER_HOST to this PC's LAN IP
# and add that address to JOBRUNNER_RETURN_ORIGINS, such as ,http://192.168.1.50:5173
Start-Process notepad.exe -ArgumentList deploy/casaos/.env -Wait
```

Build and start:

```powershell
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
docker compose -f deploy/casaos/docker-compose.yml ps
Start-Process http://localhost:8090
```

Leave `FINAIMINE_STATE_DIR` empty on Windows. Job history uses SQLite and file locks, which are unreliable on Windows folder mounts, so it lives in a Docker volume.

## Deploy on Linux

Run these as your normal user. If that user isn't in the `docker` group, put `sudo` in front of each `docker` command.

```bash
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git
cd FinAiMine-Data

# Pick where the data lives. The containers run as your user, so your user must own it.
BASE=/srv/finaimine
SERVER_IP=192.168.1.50   # this machine's LAN IP
sudo install -d -o "$(id -u)" -g "$(id -g)" "$BASE" "$BASE"/{delta_warehouse,config,notebooks,state}

# Create the settings file once, with a random signing key
if [ ! -f deploy/casaos/.env ]; then
  sed -e "s|/DATA/FinAiMine|$BASE|" \
      -e "s|/DATA/AppData/finaimine|$BASE/state|" \
      -e "s|^APP_UID=.*|APP_UID=$(id -u)|" \
      -e "s|^APP_GID=.*|APP_GID=$(id -g)|" \
      -e "s|^FINAIMINE_PROFILE=.*|FINAIMINE_PROFILE=auto|" \
      -e "s|^SERVER_HOST=.*|SERVER_HOST=$SERVER_IP|" \
      -e "s|^JOBRUNNER_RETURN_ORIGINS=.*|JOBRUNNER_RETURN_ORIGINS=http://localhost:5173,http://$SERVER_IP:5173|" \
      -e "s|^JOBRUNNER_SECRET_KEY=.*|JOBRUNNER_SECRET_KEY=$(openssl rand -hex 32)|" \
      deploy/casaos/.env.example > deploy/casaos/.env
  chmod 600 deploy/casaos/.env
fi

# Set JOBRUNNER_PASSWORD (12 or more characters)
nano deploy/casaos/.env
```

Build and start:

```bash
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
docker compose -f deploy/casaos/docker-compose.yml ps
curl -fsS http://localhost:8090/api/health
```

Then open `http://<server-ip>:8090`.

## Deploy on CasaOS

CasaOS can't build images, so both options start over SSH. Choose one. They use the same ports and project name and can't run side by side.

Replace `192.168.1.50` with your server's address in everything below. If `docker` reports a permission error, put `sudo` in front of it.

### Prepare the server (both options)

```bash
sudo install -d -o 1000 -g 1000 /DATA/FinAiMine/{delta_warehouse,config,notebooks} /DATA/AppData/finaimine
sudo install -d -o "$(id -u)" -g "$(id -g)" /DATA/FinAiMine/src
cd /DATA/FinAiMine/src
git clone https://github.com/AlexLX4773H/FinAiMine-Data.git
cd FinAiMine-Data
```

### Option A: Docker Compose over SSH (recommended)

This is the easier one to update later.

```bash
if [ ! -f deploy/casaos/.env ]; then
  sed -e "s|^SERVER_HOST=.*|SERVER_HOST=192.168.1.50|" \
      -e "s|^JOBRUNNER_RETURN_ORIGINS=.*|JOBRUNNER_RETURN_ORIGINS=http://192.168.1.50:5173|" \
      -e "s|^JOBRUNNER_SECRET_KEY=.*|JOBRUNNER_SECRET_KEY=$(openssl rand -hex 32)|" \
      deploy/casaos/.env.example > deploy/casaos/.env
  chmod 600 deploy/casaos/.env
fi

# Set JOBRUNNER_PASSWORD (12 or more characters).
# Keep FINAIMINE_PROFILE=server-12g for a 4-core, 12 GB server. Use auto for anything else.
nano deploy/casaos/.env

docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
```

Open `http://192.168.1.50:8090`.

### Option B: Install from the CasaOS web UI

This makes FinAiMine a regular app on the CasaOS dashboard.

1. Build the image and generate a signing key:

   ```bash
   docker build -f docker/Dockerfile -t finaimine-data .
   openssl rand -hex 32
   ```

2. Open [`deploy/casaos/casaos-app.yml`](deploy/casaos/casaos-app.yml) and copy its contents into a text editor. In your copy:
   - replace every `192.168.1.50` with your server's IP
   - under `finaimine-jobs`, set `JOBRUNNER_PASSWORD` and `JOBRUNNER_SECRET_KEY`
   - if you will run the dashboard, set `JOBRUNNER_RETURN_ORIGINS` to its address, such as `http://192.168.1.50:5173`
   - if your server isn't close to 4 cores and 12 GB, set every `FINAIMINE_PROFILE` to `auto` and blank the `SPARK_*_MEMORY`, `SPARK_WORKER_CORES`, `SPARK_SHUFFLE_PARTITIONS` and `INTERACTIVE_SPARK_*` values
3. In CasaOS, choose **+ → Install a customized app → Import**, paste your copy and install it.

Keep the edited copy private. It contains your password.

## First run

1. Sign in at port 8090 with `JOBRUNNER_USERNAME` (default `admin`) and your password.
2. On **Jobs**, run **Check data sources** to confirm the machine can reach every source.
3. Run **Full pipeline (incremental)**. The first run fills an empty warehouse, so it takes longer than later ones.
4. Run **Train models + predictions** if you want model estimates. The regular pipeline doesn't train.
5. On **Schedules**, add a run for weekday evenings, after NSE publishes its end-of-day files.
6. On **Users**, create an account for each person. The dashboard uses these accounts too.

Other addresses, all on the same host:

| Port | Service |
|---|---|
| 8090 | Workspace |
| 8888 | JupyterLab (contributors and admins) |
| 9080 / 9081 | Spark master / worker |
| 9180 | Spark history |
| 9040 | Spark UI of the running job |

## Settings

Settings live in `deploy/casaos/.env`. After a change, run the start command again. Compose recreates only what it needs to.

| Setting | Meaning |
|---|---|
| `JOBRUNNER_USERNAME`, `JOBRUNNER_PASSWORD` | The first admin account. The password needs at least 12 characters |
| `JOBRUNNER_SECRET_KEY` | Signs login sessions. At least 32 random characters. Changing it signs everyone out |
| `SERVER_HOST` | The address other machines use for this server |
| `JOBRUNNER_RETURN_ORIGINS` | Every address people use to open the dashboard, separated by commas. Sign-in only returns to addresses listed here |
| `JOBRUNNER_VIEWER_PREDICTIONS` | Whether Viewer accounts may see model predictions in the dashboard (`false` by default) |
| `JOBRUNNER_CLIENT_IP_HEADER` | Optional header carrying the real client IP for login rate limiting (for example `CF-Connecting-IP`). Empty by default, which uses the peer address |
| `ASSISTANT_API_URL` | Where FinAiMine-AI runs |
| `FINAIMINE_WAREHOUSE_DIR` | Delta tables on the host |
| `FINAIMINE_CONFIG_DIR` | Config files and load history. Give FinAiMine-AI the same folder when it runs on this host |
| `FINAIMINE_NOTEBOOKS_DIR` | Your notebooks |
| `FINAIMINE_STATE_DIR` | Accounts, job history and logs. Leave empty to use a Docker volume |
| `NEWSAPI_KEY`, `FMP_KEY` | Optional extra news and fundamentals |

> [!WARNING]
> Only set `JOBRUNNER_CLIENT_IP_HEADER` when a proxy in front of FinAiMine-Data (such as Cloudflare Tunnel) always overwrites that header on every request. Otherwise clients can send a fake header to bypass login rate limiting.

### Running on separate machines

Give each machine a static IP. This example uses `192.168.1.10` for Data, `.20` for AI and `.30` for the UI. In this repository's `.env`:

```ini
SERVER_HOST=192.168.1.10
JOBRUNNER_RETURN_ORIGINS=http://192.168.1.30:5173
ASSISTANT_API_URL=http://192.168.1.20:8000
```

Open port 8090 in this machine's firewall. Open 8888 too if people will use JupyterLab from other machines. If the UI's proxy address should be trusted for real client IPs, set `FORWARDED_ALLOW_IPS` to it.

### Resources and sizing

`FINAIMINE_PROFILE` decides how much CPU and memory Spark gets:

| Profile | Made for |
|---|---|
| `auto` | Any machine. Measures it each time the containers start |
| `server-12g` | A 4-core server with 12 GB |
| `laptop-32g` | A 32 GB laptop with Docker Desktop set to 20 GB and 12 CPUs |

With `auto`, FinAiMine uses about 75% of the CPUs, and 60% of the memory on Linux or 85% of what Docker Desktop has. Set `FINAIMINE_CPUS` and `FINAIMINE_MEMORY` to choose the limits yourself. Any `SPARK_*` size you set takes priority over the profile.

To see the sizes in use:

```bash
docker exec -u app $(docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs) python -m config.resources
```

Always keep `-u app` when running something inside `finaimine-jobs`. Without it, the command creates files as root that the app can't change later.

## Update

Let running jobs finish and save open notebooks first. Your data and settings are kept.

Windows, Linux and CasaOS option A:

```bash
git pull
docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
```

CasaOS option B. The path is where CasaOS normally keeps imported apps:

```bash
git pull
docker build -f docker/Dockerfile -t finaimine-data .
sudo docker compose -f /var/lib/casaos/apps/finaimine-data/docker-compose.yml up -d
```

Back up the warehouse, config and state together, with the containers stopped. The key that hides usernames in tracking requests lives in the state storage, so a warehouse restored without it can't match requests to accounts.

<details>
<summary><strong>Upgrading an older Windows install</strong></summary>

Skip these on a fresh install. Finish active jobs and save notebooks before you start.

**Move config out of a Docker volume.** Older versions kept config in a volume. The script checks its copy and refuses to overwrite a folder that already has files.

```powershell
docker compose -f deploy/casaos/docker-compose.yml stop finaimine-jobs
if ($LASTEXITCODE -ne 0) { throw 'Stop Data jobs before copying' }
.\scripts\Export-SharedConfig.ps1 -Destination C:\FinAiMine\config
# Set FINAIMINE_CONFIG_DIR=C:/FinAiMine/config in the Data and AI .env files before restarting.
```

**Retire an old Docker group.** The project used to be called `finaimine`, and briefly `finaimin-data`. This removes the old containers and keeps the volumes.

```powershell
foreach ($oldGroup in 'finaimine','finaimin-data') {
    if (docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml ps -aq) {
        docker compose -p $oldGroup -f deploy/casaos/docker-compose.yml rm --stop --force
        if ($LASTEXITCODE -ne 0) { throw "Could not retire $oldGroup" }
    }
}
```

**Import watchlists from an older AI install.** Older versions kept these in FinAiMine-AI. Use this only if both installs have the same accounts. Values already in Data are kept.

```powershell
$oldAI = docker ps -q --filter 'label=com.docker.compose.project=finaimine-ai' --filter 'label=com.docker.compose.service=finaimine-ai'
if ($oldAI) { docker stop $oldAI }
if ($LASTEXITCODE -ne 0) { throw 'Stop AI before importing preferences' }
docker volume inspect finaimine-ai_finaimine-ai-state
if ($LASTEXITCODE -ne 0) { throw 'Old AI volume not found' }
$jobs = docker compose -f deploy/casaos/docker-compose.yml ps -q finaimine-jobs
if (!$jobs) { throw 'Start Data first' }
docker run --rm --volumes-from $jobs -v finaimine-ai_finaimine-ai-state:/legacy:ro --entrypoint python finaimine-data scripts/import_ui_state.py
# Start AI again afterwards.
```

</details>

## Clean reset

> [!CAUTION]
> This permanently deletes the Delta tables, custom config, notebooks, accounts, job history and tracking requests. Back up anything you want to keep. If FinAiMine-AI runs on the same host, stop it first.

Your `.env` file is kept, so the same admin login works afterwards. Run these from the repository root.

**Windows**

```powershell
$compose = 'deploy/casaos/docker-compose.yml'
$mounts = (docker compose -f $compose config --format json | ConvertFrom-Json).services.'finaimine-jobs'.volumes
if ($LASTEXITCODE -ne 0 -or !$mounts) { throw 'Check the Compose settings first' }
$binds = @($mounts | Where-Object type -eq bind | ForEach-Object { $_.source.Replace('/', '\') })
$mounts | Format-Table type,source,target
if ((Read-Host 'Type RESET to delete Data storage') -eq 'RESET') {
    docker compose -f $compose down --volumes --remove-orphans
    if ($LASTEXITCODE -ne 0) { throw 'Stop services using Data storage before resetting' }
    # Only the default folders are cleared. Delete custom folders yourself.
    foreach ($folder in 'C:\FinAiMine\delta_warehouse','C:\FinAiMine\config','C:\FinAiMine\notebooks') {
        if ($folder -in $binds -and (Test-Path -LiteralPath $folder)) {
            Remove-Item -LiteralPath $folder -Recurse -Force -ErrorAction Stop
            New-Item -ItemType Directory -Path $folder
        }
    }
    docker compose -f $compose up -d --build --wait
}
```

**Linux**

```bash
BASE=/srv/finaimine   # the folder you chose during setup
read -rp "Type RESET to delete everything in $BASE: " answer
if [ "$answer" = RESET ]; then
  docker compose -f deploy/casaos/docker-compose.yml down --volumes --remove-orphans &&
  sudo rm -rf "${BASE:?}"/{delta_warehouse,config,notebooks,state} &&
  sudo install -d -o "$(id -u)" -g "$(id -g)" "$BASE"/{delta_warehouse,config,notebooks,state} &&
  docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
fi
```

**CasaOS**

For option B, uninstall the app in CasaOS first, run this without its two `docker compose` lines, then import the app again.

```bash
read -rp 'Type RESET to delete all FinAiMine data: ' answer
if [ "$answer" = RESET ]; then
  docker compose -f deploy/casaos/docker-compose.yml down --volumes --remove-orphans &&
  sudo rm -rf /DATA/FinAiMine/{delta_warehouse,config,notebooks} /DATA/AppData/finaimine &&
  sudo install -d -o 1000 -g 1000 /DATA/FinAiMine/{delta_warehouse,config,notebooks} /DATA/AppData/finaimine &&
  docker compose -f deploy/casaos/docker-compose.yml up -d --build --wait
fi
```

## Troubleshooting

| Problem | What to check |
|---|---|
| The workspace container keeps restarting | The password needs 12 or more characters and the secret key 32 or more. The log names the problem: `docker compose -f deploy/casaos/docker-compose.yml logs finaimine-jobs` |
| "Permission denied" under `/data` on Linux or CasaOS | The host folders must belong to `APP_UID` and `APP_GID` from `.env`. If you change those two, rebuild |
| Jobs wait forever or Spark runs out of memory | Give Docker more memory, or set `FINAIMINE_PROFILE=auto` |
| The dashboard has no data | Run the full pipeline once |
| The Assistant page says it is unavailable | Start FinAiMine-AI and check `ASSISTANT_API_URL` |

Working on the code? [CLAUDE.md](CLAUDE.md) covers the architecture, tests and conventions.
