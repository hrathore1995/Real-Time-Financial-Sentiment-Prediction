# Real-Time Financial Sentiment Pipeline

A streaming pipeline that ingests live financial news, filters and enriches
it, scores sentiment with an NLP model, and serves live per-ticker sentiment
over a REST API and dashboard.

**Go carries the entire streaming backbone** -- ingestion, filtering/routing,
and the real-time serving layer. **Python owns exactly one job**: the NLP
inference. This mirrors how these systems are actually built in production:
Go where throughput and concurrency matter, Python where the ML ecosystem
matters.

```
 RSS feeds                                                    Postgres
 (MarketWatch,        ┌───────────┐      ┌───────────┐       (durable
  WSJ Markets)   ───▶  │  ingestor │ ───▶ │  router   │       audit log)
                       │   (Go)    │      │   (Go)    │            ▲
                       └───────────┘      └─────┬─────┘            │
                     raw-news topic              │           ┌─────┴──────┐
                                                  ▼           │ sentiment  │
                                          enriched-news   ───▶│  service   │
                                             topic             │  (Python) │
                                                                └─────┬──────┘
                                                                      │
                                                          sentiment-results
                                                                topic
                                                                      │
                                                                      ▼
                                                              ┌──────────────┐
                                                              │  aggregator  │
                                                              │     (Go)     │
                                                              │  REST API +  │
                                                              │  dashboard   │
                                                              └──────────────┘
```

## What each piece does

- **ingestor (Go)** -- polls RSS feeds concurrently (one goroutine per feed),
  dedups articles it's already seen with a mutex-protected cache, and
  publishes new ones to Redpanda.
- **router (Go)** -- a small worker pool (goroutines + channels) that filters
  articles down to ones mentioning a tracked ticker, tags them with the
  matched tickers, and republishes. Uses manual offset commits so a message
  is only acknowledged after it's been successfully routed.
- **sentiment service (Python)** -- the only Python piece. Runs a HuggingFace
  DistilBERT sentiment classifier on each headline, persists the result to
  Postgres, and republishes it.
- **aggregator (Go)** -- a background goroutine owns the Kafka consumer loop
  and maintains a rolling sentiment average per ticker in memory, guarded by
  a `sync.RWMutex`. HTTP handlers read that state concurrently and serve it
  as JSON plus a live-refreshing dashboard.

## Prerequisites

- Docker Desktop (for Redpanda + Postgres)
- Go 1.21+ (`brew install go`)
- Python 3.10+
- ~2GB free RAM for the containers, plus ~1GB for the sentiment model

Everything here is free and runs entirely locally -- no AWS, no API keys.

## Setup

```bash
# 1. Start the infra (Redpanda + Postgres)
docker compose up -d

# 2. Install Go dependencies
cd go-services
go mod tidy
cd ..

# 3. Install Python dependencies (a virtualenv is recommended)
cd python-service
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cd ..
```

## Running it

Open four terminals:

```bash
# Terminal 1
cd go-services && go run ./ingestor

# Terminal 2
cd go-services && go run ./router

# Terminal 3
cd go-services && go run ./aggregator

# Terminal 4
cd python-service && source .venv/bin/activate && python sentiment_service.py
```

Then open **http://localhost:8080** for the live dashboard, and optionally
**http://localhost:8085** (Redpanda Console) to watch messages flow through
each topic in real time.

The ingestor polls every 30 seconds. If you want fresher content for a demo
recording, restart the ingestor right before you record -- its dedup cache
is in-memory, so a fresh process will treat everything currently in the feed
as new and push it through immediately.

