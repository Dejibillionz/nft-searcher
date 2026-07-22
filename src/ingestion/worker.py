"""Ingestion worker.

Polls ingestion_queue (fed by the chain listeners and reconciliation backfills),
resolves each NFT's image, computes its pHash + CLIP embedding, and upserts it
into nft_index.

Run as a long-lived process (pm2 / systemd / Replit "Always On" background worker).
Safe to run multiple instances in parallel — uses `FOR UPDATE SKIP LOCKED`.
"""

import io
import json
import os
import time

import imagehash  # noqa: F401  (imported for side effects used by hashing.py)
import psycopg2
import requests
from PIL import Image
from web3 import Web3

from hashing import compute_clip_embedding, compute_phash_bits

DATABASE_URL = os.environ["DATABASE_URL"]
ALCHEMY_MONAD_HTTP_URL = os.environ.get("ALCHEMY_MONAD_HTTP_URL")
HELIUS_API_KEY = os.environ.get("HELIUS_API_KEY")
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "3"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "5"))
MAX_ATTEMPTS = int(os.environ.get("MAX_ATTEMPTS", "3"))

ERC721_ABI = json.loads(
    '[{"constant":true,"inputs":[{"name":"tokenId","type":"uint256"}],'
    '"name":"tokenURI","outputs":[{"name":"","type":"string"}],'
    '"stateMutability":"view","type":"function"}]'
)

w3 = Web3(Web3.HTTPProvider(ALCHEMY_MONAD_HTTP_URL)) if ALCHEMY_MONAD_HTTP_URL else None


def resolve_uri(uri: str) -> str:
    if uri.startswith("ipfs://"):
        return uri.replace("ipfs://", "https://ipfs.io/ipfs/")
    return uri


def extract_image_url(metadata: dict) -> str:
    """Try common NFT metadata image fields in priority order."""
    for field in ("image", "image_url", "image_data", "animation_url"):
        val = metadata.get(field, "")
        if val and isinstance(val, str):
            # Skip on-chain SVG data URIs — they're already an image but not
            # fetchable as a URL; the worker can't download and hash them yet.
            if val.startswith("data:"):
                continue
            return resolve_uri(val)
    return ""


def resolve_evm_metadata(contract_address: str, token_id: str):
    if w3 is None:
        raise RuntimeError("ALCHEMY_MONAD_HTTP_URL not configured")
    contract = w3.eth.contract(address=Web3.to_checksum_address(contract_address), abi=ERC721_ABI)
    raw_uri = contract.functions.tokenURI(int(token_id)).call()
    uri = resolve_uri(raw_uri)

    resp = requests.get(uri, timeout=15)
    resp.raise_for_status()

    # tokenURI should return JSON metadata, but some contracts return a plain
    # image URL directly or a non-JSON body (HTML error pages, empty strings).
    content_type = resp.headers.get("content-type", "")
    if "json" in content_type or resp.text.lstrip().startswith("{"):
        try:
            metadata = resp.json()
            image_url = extract_image_url(metadata)
            return image_url, metadata
        except ValueError:
            pass

    # tokenURI points directly to an image (content-type: image/*).
    if content_type.startswith("image/"):
        return uri, {}

    # Not JSON — treat the body as a direct image URL if it looks like one.
    body = resp.text.strip()
    if body.startswith("http") or body.startswith("ipfs://"):
        image_url = resolve_uri(body)
        return image_url, {}

    # Last resort: the tokenURI itself ends with an image extension.
    if uri.lower().endswith((".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg")):
        return uri, {}

    raise ValueError(f"could not extract image URL from tokenURI response (content-type: {content_type!r})")


def resolve_solana_metadata(mint_address: str):
    if not HELIUS_API_KEY:
        raise RuntimeError("HELIUS_API_KEY not configured")
    resp = requests.post(
        f"https://mainnet.helius-rpc.com/?api-key={HELIUS_API_KEY}",
        json={"jsonrpc": "2.0", "id": "1", "method": "getAsset", "params": {"id": mint_address}},
        timeout=15,
    )
    resp.raise_for_status()
    result = resp.json().get("result", {}) or {}
    content = result.get("content", {}) or {}
    image_url = (content.get("links", {}) or {}).get("image", "")
    metadata = content.get("metadata", {}) or {}
    return image_url, metadata


def process_job(conn, job):
    job_id, chain, contract_address, token_id, source = job

    try:
        if chain == "solana":
            image_url, metadata = resolve_solana_metadata(contract_address)
        else:
            image_url, metadata = resolve_evm_metadata(contract_address, token_id)

        if not image_url:
            raise ValueError("no image URL found in resolved metadata")

        img_resp = requests.get(image_url, timeout=20)
        img_resp.raise_for_status()
        image = Image.open(io.BytesIO(img_resp.content)).convert("RGB")

        phash_bits = compute_phash_bits(image)
        embedding = compute_clip_embedding(image)

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO nft_index
                    (chain, contract_address, token_id, source, image_url, phash, clip_embedding, metadata)
                VALUES (%s, %s, %s, %s, %s, %s::bit(64), %s, %s)
                ON CONFLICT (chain, contract_address, token_id)
                DO UPDATE SET image_url = EXCLUDED.image_url,
                              phash = EXCLUDED.phash,
                              clip_embedding = EXCLUDED.clip_embedding,
                              metadata = EXCLUDED.metadata,
                              indexed_at = now()
                """,
                (chain, contract_address, token_id, source, image_url, phash_bits, embedding, json.dumps(metadata)),
            )
            cur.execute("UPDATE ingestion_queue SET status = 'done' WHERE id = %s", (job_id,))
        conn.commit()
        print(f"[worker] indexed {chain}:{contract_address}:{token_id}")

    except Exception as err:  # noqa: BLE001 — worker must never crash on a bad NFT
        conn.rollback()
        with conn.cursor() as cur:
            # If attempts left, set back to 'pending' for retry on the next
            # poll cycle. Only mark 'failed' once MAX_ATTEMPTS is exhausted.
            cur.execute(
                """UPDATE ingestion_queue
                   SET status = CASE WHEN attempts + 1 < %s THEN 'pending' ELSE 'failed' END,
                       attempts = attempts + 1,
                       error = %s
                   WHERE id = %s""",
                (MAX_ATTEMPTS, str(err), job_id),
            )
        conn.commit()
        print(f"[worker] failed job {job_id} ({chain}:{contract_address}:{token_id}): {err}")


def main():
    conn = psycopg2.connect(DATABASE_URL)
    print("[worker] started, polling ingestion_queue...")

    while True:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, chain, contract_address, token_id, source
                FROM ingestion_queue
                WHERE status = 'pending' AND attempts < %s
                ORDER BY created_at ASC
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (MAX_ATTEMPTS, BATCH_SIZE),
            )
            jobs = cur.fetchall()
            if jobs:
                job_ids = [j[0] for j in jobs]
                cur.execute("UPDATE ingestion_queue SET status = 'processing' WHERE id = ANY(%s)", (job_ids,))
        conn.commit()

        for job in jobs:
            process_job(conn, job)

        if not jobs:
            time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
