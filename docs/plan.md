# Fin AI Mine — Project Plan

> **AI-powered Stock Market Analysis & Prediction System**
> LangChain · PySpark · Delta Lake · Ollama (Qwen 3 8B) · FastAPI · React

---

## 1. Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                       React Frontend                        │
│   Chat Interface  ·  Stock Dashboard  ·  Per-Stock Chat     │
└──────────────────────────┬──────────────────────────────────┘
                           │ REST / WebSocket
┌──────────────────────────▼──────────────────────────────────┐
│                     FastAPI Backend                          │
│   /chat  ·  /stocks  ·  /predict  ·  /dashboard             │
└──────┬───────────────────┬──────────────────────────────────┘
       │                   │
┌──────▼──────┐   ┌────────▼─────────────────────────────────┐
│  LangChain  │   │        PySpark + Delta Lake               │
│  Agent      │   │  Bronze → Silver → Gold (Medallion)       │
│  (Ollama)   │   │  ETL Pipelines · Feature Engineering      │
└──────┬──────┘   └────────┬─────────────────────────────────┘
       │                   │
       └───────┬───────────┘
               │ Tool Calls / SQL Queries
┌──────────────▼──────────────────────────────────────────────┐
│              Delta Tables (Local Storage)                    │
│  stock_prices · news · fundamentals · mutual_funds · preds  │
└─────────────────────────────────────────────────────────────┘
```

---

## 2. Data Sources (Free / Free-Tier API Key)

| Data Type | Source | Cost | Notes |
|-----------|--------|------|-------|
| **Historical Prices** | [yfinance](https://pypi.org/project/yfinance/) | Free | Yahoo Finance wrapper — OHLCV, dividends, splits |
| **Real-time Quotes** | [Alpha Vantage](https://www.alphavantage.co/) | Free (25 req/day) | Sign up for free API key; intraday, daily, weekly |
| **Stock News** | [NewsAPI](https://newsapi.org/) | Free (100 req/day) | Financial news by keyword/ticker |
| **Stock News (alt)** | [Finnhub](https://finnhub.io/) | Free (60 req/min) | Company news, sentiment, SEC filings |
| **Fundamentals** | [Financial Modeling Prep](https://financialmodelingprep.com/) | Free (250 req/day) | Income stmt, balance sheet, ratios |
| **Mutual Funds** | [mftool](https://pypi.org/project/mftool/) / [AMFI NAV](https://www.amfiindia.com/spages/NAVAll.txt) | Free | Indian MF NAV data; for US use yfinance |
| **SEC Filings** | [SEC EDGAR API](https://www.sec.gov/edgar/sec-api-documentation) | Free | 10-K, 10-Q filings — no key needed |
| **Crypto (optional)** | [CoinGecko](https://www.coingecko.com/en/api) | Free | Prices, market cap, volume |
| **Sentiment** | [VADER / FinBERT](https://huggingface.co/ProsusAI/finbert) | Free | Run locally for news sentiment scoring |

> **Recommended starting combo:** `yfinance` (prices) + `NewsAPI` (news) + `Financial Modeling Prep` (fundamentals) + `mftool` (MFs).

---

## 3. Medallion Architecture — Delta Lake Tables

### 3.1 Bronze Layer (Raw Ingestion)
| Table | Source | Schema |
|-------|--------|--------|
| `bronze_prices` | yfinance / Alpha Vantage | `ticker, date, open, high, low, close, volume, adj_close, _ingested_at` |
| `bronze_news` | NewsAPI / Finnhub | `ticker, headline, source, url, published_at, content, _ingested_at` |
| `bronze_fundamentals` | FMP / yfinance | `ticker, period, revenue, net_income, eps, pe_ratio, ..., _ingested_at` |
| `bronze_mutual_funds` | mftool / yfinance | `scheme_code, scheme_name, nav, date, _ingested_at` |

### 3.2 Silver Layer (Cleaned & Enriched)
| Table | Transformations |
|-------|----------------|
| `silver_prices` | Deduplicated, null-filled, typed, partitioned by `ticker` |
| `silver_news` | Deduplicated, sentiment score added (VADER/FinBERT), linked to ticker |
| `silver_fundamentals` | Normalized schemas across sources, QoQ/YoY changes computed |
| `silver_mutual_funds` | Cleaned NAV history, returns calculated |

### 3.3 Gold Layer (Analytics-Ready)
| Table | Purpose |
|-------|---------|
| `gold_stock_features` | Technical indicators (SMA, EMA, RSI, MACD, Bollinger), rolling stats |
| `gold_sentiment_agg` | Daily avg sentiment per ticker, news volume |
| `gold_predictions` | Model predictions: `ticker, date, predicted_close, confidence, model_version` |
| `gold_portfolio_summary` | Aggregated portfolio metrics for dashboard |

---

## 4. Local Spark + Delta Lake Setup

### 4.1 Install Prerequisites

```bash
# Python 3.10+ recommended
pip install pyspark==3.5.3 delta-spark==3.2.1
pip install yfinance mftool newsapi-python requests pandas
```

### 4.2 Java Requirement
PySpark needs Java 11 or 17:
```bash
# Windows — download from https://adoptium.net/
# Set JAVA_HOME environment variable
# Verify:
java -version
```

### 4.3 Spark Session Configuration

```python
# config/spark_config.py
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("FinAIMine")
        .master("local[*]")                         # all local cores
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalogExtension")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.warehouse.dir", "./delta_warehouse")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
```

### 4.4 Delta Table Storage Layout

```
delta_warehouse/
├── bronze/
│   ├── prices/          # Delta table
│   ├── news/
│   ├── fundamentals/
│   └── mutual_funds/
├── silver/
│   ├── prices/
│   ├── news/
│   ├── fundamentals/
│   └── mutual_funds/
└── gold/
    ├── stock_features/
    ├── sentiment_agg/
    ├── predictions/
    └── portfolio_summary/
```

---

## 5. LLM Setup — Ollama + Qwen 3 8B

### 5.1 Install & Run

```bash
# Install Ollama → https://ollama.com/download
ollama pull qwen3:8b
ollama serve                    # runs on http://localhost:11434
```

### 5.2 LangChain Integration

```python
from langchain_ollama import ChatOllama

llm = ChatOllama(
    model="qwen3:8b",
    base_url="http://localhost:11434",
    temperature=0.3,
)
```

---

## 6. LangChain Agent Design

### 6.1 Agent Tools

| Tool Name | Description |
|-----------|-------------|
| `query_stock_prices` | SQL query on `gold_stock_features` Delta table |
| `query_news_sentiment` | Fetch recent sentiment for a ticker from `gold_sentiment_agg` |
| `get_fundamentals` | Pull latest fundamentals from `silver_fundamentals` |
| `get_predictions` | Return latest model predictions from `gold_predictions` |
| `run_technical_analysis` | Compute on-demand indicators for a ticker |
| `search_news` | Full-text search across `silver_news` |
| `compare_stocks` | Side-by-side comparison of N tickers |

### 6.2 Agent Architecture

```python
# agent/agent.py
from langchain.agents import create_tool_calling_agent, AgentExecutor
from langchain_core.prompts import ChatPromptTemplate
from prompts import SYSTEM_PROMPT

prompt = ChatPromptTemplate.from_messages([
    ("system", SYSTEM_PROMPT),
    ("human", "{input}"),
    ("placeholder", "{agent_scratchpad}"),
])

agent = create_tool_calling_agent(llm, tools, prompt)
executor = AgentExecutor(agent=agent, tools=tools, verbose=True)
```

---

## 7. FastAPI Backend

### 7.1 Endpoints

| Method | Endpoint | Purpose |
|--------|----------|---------|
| `POST` | `/api/chat` | Send message → LangChain agent → response |
| `GET` | `/api/stocks` | List tracked tickers with latest price & change |
| `GET` | `/api/stocks/{ticker}` | Full detail: price, indicators, sentiment, fundamentals |
| `GET` | `/api/stocks/{ticker}/predict` | Latest prediction for a ticker |
| `GET` | `/api/dashboard` | Aggregated dashboard data (top movers, portfolio) |
| `POST` | `/api/stocks/{ticker}/chat` | Per-stock contextual chat |
| `WebSocket` | `/ws/chat` | Streaming chat responses |

### 7.2 Project Structure (3 Repositories)

```
FinAiMine-UI/                   # Repo 1 — Frontend
├── src/
│   ├── components/
│   │   ├── Chat.tsx            # Chat interface component
│   │   ├── StockCard.tsx       # Dashboard stock card
│   │   ├── StockChart.tsx      # Candlestick / line chart
│   │   └── Sidebar.tsx         # Navigation sidebar
│   ├── pages/
│   │   ├── Dashboard.tsx       # Stock dashboard with watchlist
│   │   ├── StockDetail.tsx     # Per-stock detail + chat
│   │   └── ChatPage.tsx        # Global AI chat
│   ├── services/
│   │   └── api.ts              # Axios/fetch wrappers for FastAPI
│   ├── App.tsx
│   ├── main.tsx
│   └── index.css
├── public/
├── package.json
├── vite.config.ts
├── .env                        # VITE_API_URL (gitignored)
├── .gitignore
└── README.md

FinAiMine-AI/                   # Repo 2 — LangChain + FastAPI
├── main.py                     # FastAPI app entry
├── prompts.py                  # System prompt / master prompt
├── config/
│   └── settings.py             # API keys, paths, env vars
├── agent/
│   ├── agent.py                # LangChain agent setup
│   ├── tools.py                # Agent tool definitions
│   └── chains.py               # Custom chains (prediction, analysis)
├── api/
│   ├── routes_chat.py          # Chat endpoints
│   ├── routes_stocks.py        # Stock data endpoints
│   └── routes_dashboard.py     # Dashboard endpoints
├── models/
│   └── sentiment.py            # VADER / FinBERT scoring
├── requirements.txt
├── .env                        # OLLAMA_URL, API keys (gitignored)
├── .gitignore
└── README.md

FinAiMine-Data/                 # Repo 3 — PySpark + Delta Lake
├── config/
│   ├── spark_config.py         # Spark session factory
│   └── settings.py             # Data source keys, warehouse path
├── etl/
│   ├── ingest_prices.py        # Bronze: yfinance → Delta
│   ├── ingest_news.py          # Bronze: NewsAPI → Delta
│   ├── ingest_fundamentals.py  # Bronze: FMP → Delta
│   ├── ingest_mutual_funds.py  # Bronze: mftool → Delta
│   ├── transform_silver.py     # Bronze → Silver transforms
│   └── transform_gold.py       # Silver → Gold feature eng.
├── models/
│   ├── predictor.py            # ML prediction (sklearn/xgboost)
│   └── train.py                # Model training pipeline
├── delta_warehouse/            # Local Delta tables (gitignored)
├── requirements.txt
├── .env                        # Data source API keys (gitignored)
├── .gitignore
└── README.md
```

> **Inter-repo communication:** FinAiMine-AI reads Delta tables written by FinAiMine-Data via a shared `delta_warehouse/` path configured in each repo's `.env`.

---

## 8. Frontend — React UI

### 8.1 Pages & Components

| Page | Features |
|------|----------|
| **Dashboard** | Watchlist grid, top movers, market summary cards, mini-charts (sparklines) |
| **Stock Detail** | Candlestick chart, indicators overlay, sentiment timeline, fundamentals table, prediction card |
| **Chat** | Global chat with the AI agent — can ask about any stock/market |
| **Stock Chat** | Contextual chat pre-loaded with a specific stock's data |

### 8.2 Tech Stack

- **Vite + React 18** (TypeScript)
- **Lightweight Charting:** [lightweight-charts](https://github.com/nicholasgasior/lightweight-charts) (TradingView) or Recharts
- **Styling:** Vanilla CSS with dark theme, glassmorphism cards
- **State:** React Context or Zustand
- **HTTP:** Axios or fetch
- **WebSocket:** Native WebSocket API for streaming chat

---

## 9. Cloud Hosting (Free / Low-Cost)

| Component | Platform | Cost | Notes |
|-----------|----------|------|-------|
| **React Frontend** | [Vercel](https://vercel.com) or [Cloudflare Pages](https://pages.cloudflare.com) | Free | Automatic deploys from Git |
| **FastAPI Backend** | [Render](https://render.com) (free tier) | Free | 512 MB RAM, spins down on idle |
| **FastAPI (alt)** | [Railway](https://railway.app) | Free $5/mo credit | Better for always-on; good free tier |
| **FastAPI (alt)** | [Fly.io](https://fly.io) | Free (3 shared VMs) | Good for small APIs |
| **LLM (cloud fallback)** | [Groq](https://groq.com) free API | Free | Ultra-fast inference; swap Ollama for Groq when deploying |
| **Database (if needed)** | [Supabase](https://supabase.com) / [Neon](https://neon.tech) | Free tier | Postgres for user auth, sessions |

> **Key Insight:** For cloud deployment, swap Ollama (local) → **Groq API** (free, fast) or **Google Gemini API** (free tier) since you can't run Ollama on free hosting tiers. Keep the LangChain agent code identical — just swap the LLM provider.

### 9.1 Deployment Flow

```
GitHub Repo
  ├── Push to main
  ├── Vercel auto-deploys /ui → frontend
  └── Render/Railway auto-deploys / → FastAPI backend
       └── Backend connects to Groq/Gemini for LLM
       └── Delta tables → convert to Parquet on cloud or use Supabase for storage
```

---

## 10. Implementation Phases

### Phase 1 — Foundation (Week 1-2)
- [ ] Set up project structure, virtual env, dependencies
- [ ] Install Java, PySpark, Delta Lake locally
- [ ] Create `spark_config.py` with working Spark session
- [ ] Write Bronze ETL: `ingest_prices.py` (yfinance) — verify Delta tables write/read
- [ ] Install Ollama + pull `qwen3:8b`
- [ ] Create `prompts.py` with system prompt
- [ ] Basic LangChain agent with 1 tool (query prices)
- [ ] FastAPI skeleton with `/api/chat` endpoint

### Phase 2 — Data Pipeline (Week 3)
- [ ] Write remaining Bronze ETL scripts (news, fundamentals, MFs)
- [ ] Build Silver transforms (cleaning, dedup, sentiment scoring)
- [ ] Build Gold transforms (technical indicators, feature engineering)
- [ ] Schedule ETL runs (APScheduler or cron)

### Phase 3 — AI Agent (Week 4)
- [ ] Implement all agent tools (§6.1)
- [ ] Add prediction model (XGBoost/sklearn on `gold_stock_features`)
- [ ] Wire predictions into Gold table and agent tools
- [ ] Add per-stock chat context injection
- [ ] Test agent end-to-end

### Phase 4 — Frontend (Week 5-6)
- [ ] Scaffold Vite + React app
- [ ] Build Dashboard page with stock cards + sparklines
- [ ] Build Stock Detail page with charts + indicators
- [ ] Build Chat interface (global + per-stock)
- [ ] Connect to FastAPI via REST + WebSocket
- [ ] Dark theme, animations, polish

### Phase 5 — Deploy & Polish (Week 7)
- [ ] Deploy frontend to Vercel
- [ ] Deploy backend to Render/Railway
- [ ] Swap LLM to Groq/Gemini for cloud
- [ ] Add auth (optional — JWT via Supabase)
- [ ] Write README, document API

---

## 11. Key Dependencies

```txt
# requirements.txt
fastapi>=0.115.0
uvicorn[standard]>=0.30.0
pyspark==3.5.3
delta-spark==3.2.1
langchain>=0.3.0
langchain-ollama>=0.2.0
langchain-core>=0.3.0
yfinance>=0.2.40
mftool>=0.3
newsapi-python>=0.2.7
requests>=2.31.0
pandas>=2.2.0
scikit-learn>=1.5.0
xgboost>=2.1.0
vaderSentiment>=3.3.2
python-dotenv>=1.0.0
pydantic>=2.0
apscheduler>=3.10.0
websockets>=12.0
```

---

## 12. Quick-Start Commands

```bash
# 1. Clone & setup
git clone <repo-url> && cd fin-ai-mine
python -m venv .venv && .venv\Scripts\activate
pip install -r requirements.txt

# 2. Set API keys
cp .env.example .env
# Edit .env → add NEWSAPI_KEY, FMP_KEY, ALPHA_VANTAGE_KEY

# 3. Run Ollama
ollama pull qwen3:8b && ollama serve

# 4. Run initial ETL
python -m etl.ingest_prices
python -m etl.ingest_news

# 5. Start FastAPI
uvicorn main:app --reload --port 8000

# 6. Start Frontend
cd ui && npm install && npm run dev
```
