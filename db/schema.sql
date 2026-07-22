-- NFT Image Search — unified schema
-- Requires the pgvector extension (available on Supabase, Neon, RDS w/ extension, or self-hosted)

CREATE EXTENSION IF NOT EXISTS vector;

-- Main index: one row per NFT, regardless of chain or source
CREATE TABLE IF NOT EXISTS nft_index (
    id BIGSERIAL PRIMARY KEY,
    chain TEXT NOT NULL,                  -- 'monad', 'solana', 'ethereum', 'base', etc.
    contract_address TEXT NOT NULL,       -- contract address (EVM) or mint address (Solana)
    token_id TEXT,                        -- NULL for Solana (each mint is its own address)
    source TEXT NOT NULL,                 -- 'chain_listener', 'opensea', 'magiceden'
    collection_slug TEXT,
    image_url TEXT NOT NULL,
    phash BIT(64),                        -- perceptual hash for fast near-exact matching
    clip_embedding VECTOR(512),           -- CLIP ViT-B/32 embedding for similarity search
    metadata JSONB,                       -- traits, name, description, raw source payload
    indexed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (chain, contract_address, token_id)
);

CREATE INDEX IF NOT EXISTS idx_nft_phash ON nft_index USING btree (phash);
CREATE INDEX IF NOT EXISTS idx_nft_clip_embedding ON nft_index
    USING ivfflat (clip_embedding vector_cosine_ops) WITH (lists = 100);
CREATE INDEX IF NOT EXISTS idx_nft_chain_contract ON nft_index (chain, contract_address);

-- Work queue: chain listeners and backfill jobs push here,
-- the ingestion worker pulls, resolves metadata/image, and hashes it.
CREATE TABLE IF NOT EXISTS ingestion_queue (
    id BIGSERIAL PRIMARY KEY,
    chain TEXT NOT NULL,
    contract_address TEXT NOT NULL,
    token_id TEXT,
    source TEXT NOT NULL,                 -- 'chain_listener', 'opensea', 'magiceden'
    status TEXT NOT NULL DEFAULT 'pending', -- pending | processing | done | failed
    attempts INT NOT NULL DEFAULT 0,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_queue_status ON ingestion_queue (status, created_at);

-- Optional: collections a user has explicitly registered for tracking
-- (used for the "register a contract" flow rather than full auto-discovery)
CREATE TABLE IF NOT EXISTS tracked_collections (
    id BIGSERIAL PRIMARY KEY,
    chain TEXT NOT NULL,
    contract_address TEXT NOT NULL,
    collection_slug TEXT,
    added_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (chain, contract_address)
);
