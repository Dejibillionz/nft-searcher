# NFT Image Search

Upload a picture, find which NFT it is — across Monad and Solana, indexed in
near-real-time from on-chain mints rather than waiting on marketplace APIs.

## How it fits together

```
Monad mints  ──▶ monadListener.js ─┐
                                    ├──▶ ingestion_queue ──▶ worker.py ──▶ nft_index
Solana mints ──▶ solanaWebhook.js ─┘         ▲                              │
                                              │                              │
OpenSea/Magic Eden ─▶ reconciliation scripts ┘                              │
                        (hourly cron, catches gaps)                          │
                                                                              ▼
                                                                    search_api.py
                                                                    POST /search
                                                                    (image in, matches out)
```

- **Chain listeners** are the primary source of truth — they catch mints within
  seconds, straight from the chain, so there's no dependency on OpenSea's or
  Magic Eden's own indexing lag.
- **Reconciliation scripts** run on a schedule and only fill gaps (downtime,
  dropped events, pre-existing collections) — never the main path.
- **The ingestion worker** is the one place that resolves metadata, downloads
  images, and computes both a pHash (fast, catches exact/near-exact matches)
  and a CLIP embedding (catches cropped/filtered/edited matches).
- **The search API** computes the same two signals for the uploaded image and
  queries both, merging results.

## Setup

### 1. Database

Provision Postgres with the `pgvector` extension (Supabase and Neon have this
built in). Then:

```bash
psql "$DATABASE_URL" -f db/schema.sql
```

### 2. Environment

```bash
cp .env.example .env
# fill in DATABASE_URL, Alchemy Monad URLs, Helius key, OpenSea key, etc.
```

### 3. Install dependencies

```bash
npm install
pip install -r requirements.txt --break-system-packages   # if running in a managed env like Replit
```

### 4. Run the components

Each of these should run as its own long-lived process (Replit "Always On"
background workers, pm2, or systemd units):

```bash
# Chain listeners
npm run listen:monad
npm run listen:solana

# Ingestion worker (Python — resolves metadata, hashes images, writes to nft_index)
python src/ingestion/worker.py

# Search API
uvicorn search_api:app --app-dir src/api --host 0.0.0.0 --port 8000
```

### 5. Register Helius webhook

Point a Helius webhook at `https://<your-solana-webhook-host>/webhooks/helius`
for `NFT_MINT` events on the collections/programs you care about. See
https://docs.helius.dev/webhooks.

### 6. Schedule reconciliation (optional but recommended)

```bash
# crontab -e
0 * * * * cd /path/to/project && python src/reconciliation/opensea_backfill.py
15 * * * * cd /path/to/project && python src/reconciliation/magiceden_backfill.py
```

## Using the search API

```bash
curl -X POST https://<your-host>/search \
  -F "file=@/path/to/uploaded-image.png"
```

Returns:

```json
{
  "matches": [
    {
      "chain": "monad",
      "contract_address": "0x...",
      "token_id": "4821",
      "match_type": "exact_or_near_exact",
      "score": 0.94,
      "image_url": "https://...",
      "metadata": { "...": "..." }
    }
  ],
  "query_phash": "0101...".
}
```

## Known limitations / things to revisit as you scale

- **ERC-721 only** for the Monad listener as written — ERC-1155 mints fire
  `TransferSingle`/`TransferBatch` instead of `Transfer`, so add a second
  filter if any of your tracked contracts are 1155s.
- **New/unregistered collections** aren't auto-discovered — you register a
  contract address (or OpenSea slug / Magic Eden symbol) explicitly. Auto-
  discovering every new ERC-721 deployment or Metaplex collection chain-wide
  is possible but noisy and expensive; only worth it if broad coverage matters
  more than cost.
- **Magic Eden backfill only sees currently-listed items**, not full
  collections — treat it as a supplementary signal, with the Helius webhook
  listener as the real source of truth for Solana.
- **CLIP model** (`ViT-B-32`) is a reasonable default; swap to `ViT-L-14` in
  `hashing.py` for better accuracy on visually similar generative collections,
  at the cost of slower inference.
- **Duplicate/near-duplicate art** within a collection (shared trait layers)
  means multiple matches can legitimately tie — the API returns ranked
  candidates, not a single guaranteed answer, and the frontend should show
  metadata (traits, token ID) to help disambiguate.
