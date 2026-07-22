# TRACE — NFT Image Search

Upload an image, find the NFT. Uses perceptual hashing (pHash) for exact/near-exact matches and CLIP embeddings for visually similar matches.

## Stack

- **API:** Python 3.11 + FastAPI + uvicorn, served on port 5000
- **DB:** PostgreSQL (Replit built-in) with the `pgvector` extension
- **Ingestion:** Python worker (`src/ingestion/worker.py`) polls `ingestion_queue`
- **Chain listeners:** Node.js — Monad (WebSocket via Alchemy) + Solana (Helius webhook)
- **Backfills:** Python scripts for OpenSea (Monad) and Magic Eden (Solana)

## How to run

The main web app starts automatically via the **Start application** workflow:

```
uvicorn search_api:app --app-dir src/api --host 0.0.0.0 --port 5000
```

## Project layout

```
src/
  api/
    search_api.py          # FastAPI app — POST /search, GET /health
    static/index.html      # TRACE dashboard UI
  ingestion/
    hashing.py             # pHash + CLIP embedding (shared by worker & API)
    worker.py              # Polls ingestion_queue, downloads images, indexes them
    seeder.py              # One-shot OpenSea backfill seeder for Monad collections
  listeners/
    monadListener.js       # Watches ERC-721 Transfer events via Alchemy WS
    solanaWebhook.js       # Receives Helius NFT_MINT webhook pushes
  reconciliation/
    opensea_backfill.py    # Periodic OpenSea reconciliation (cron)
    magiceden_backfill.py  # Periodic Magic Eden reconciliation (cron)
db/
  schema.sql               # Postgres schema (nft_index, ingestion_queue, tracked_collections)
```

## Required secrets (for full functionality)

| Secret | Used by | Notes |
|--------|---------|-------|
| `OPENSEA_API_KEY` | seeder.py, opensea_backfill.py | OpenSea API v2 key |
| `ALCHEMY_MONAD_HTTP_URL` | worker.py | Alchemy HTTP RPC for Monad |
| `ALCHEMY_MONAD_WSS_URL` | monadListener.js | Alchemy WebSocket for Monad |
| `HELIUS_API_KEY` | worker.py | Helius RPC for Solana metadata |
| `HELIUS_WEBHOOK_SECRET` | solanaWebhook.js | Auth header for Helius webhook |

The search API (`POST /search`) only needs `DATABASE_URL` (auto-provided by Replit).

## Database

Schema is in `db/schema.sql`. Applied automatically on first run.
- `nft_index` — one row per NFT, stores pHash + CLIP embedding
- `ingestion_queue` — work queue for the ingestion worker
- `tracked_collections` — optional registry of contracts to track

## User preferences

- Keep the existing project structure and stack
