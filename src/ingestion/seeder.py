"""OpenSea back-fill seeder for Monad NFT collections.

Fetches all Monad collections from OpenSea, then for each collection walks
its NFTs and inserts them directly into nft_index with phash + CLIP embeddings.

Skips tokens already in the index so it is safe to re-run / resume.

Usage:
    cd src/ingestion && python seeder.py

Env vars used (same as worker.py):
    DATABASE_URL, OPENSEA_API_KEY
"""

import io
import json
import os
import sys
import time

import psycopg2
import psycopg2.extras
import requests
from PIL import Image

# hashing.py lives next to this file
sys.path.insert(0, os.path.dirname(__file__))
from hashing import compute_clip_embedding, compute_phash_bits  # noqa: E402

DATABASE_URL = os.environ["DATABASE_URL"]
OPENSEA_API_KEY = os.environ.get("OPENSEA_API_KEY", "")

OPENSEA_BASE = "https://api.opensea.io/api/v2"
CHAIN = "monad"

# How long to pause between OpenSea API calls (seconds) to stay under rate limits
API_DELAY = 0.25
# Timeout for image downloads
IMAGE_TIMEOUT = 20
# How many consecutive image-download failures before we give up on a collection
MAX_COLLECTION_ERRORS = 20


def opensea_get(path: str, params: dict | None = None) -> dict:
    """GET from OpenSea with API key and simple retry on 429."""
    url = f"{OPENSEA_BASE}{path}"
    headers = {"x-api-key": OPENSEA_API_KEY, "accept": "application/json"}
    for attempt in range(5):
        resp = requests.get(url, headers=headers, params=params, timeout=30)
        if resp.status_code == 429:
            wait = 2 ** attempt
            print(f"  [seeder] rate limited, waiting {wait}s…")
            time.sleep(wait)
            continue
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError(f"Failed to GET {url} after retries")


def resolve_image_url(raw_url: str) -> str:
    """Convert ipfs:// → https://ipfs.io/ipfs/… for download."""
    if raw_url.startswith("ipfs://"):
        return "https://ipfs.io/ipfs/" + raw_url[7:]
    return raw_url


def download_image(url: str) -> Image.Image | None:
    """Download and open an image; returns None on failure."""
    try:
        url = resolve_image_url(url)
        resp = requests.get(url, timeout=IMAGE_TIMEOUT, stream=True)
        resp.raise_for_status()
        ct = resp.headers.get("content-type", "")
        if not ct.startswith("image/"):
            return None
        return Image.open(io.BytesIO(resp.content)).convert("RGB")
    except Exception as exc:
        print(f"    [seeder] image download failed ({url[:80]}): {exc}")
        return None


def already_indexed(cur, contract_address: str, token_id: str) -> bool:
    cur.execute(
        "SELECT 1 FROM nft_index WHERE chain=%s AND contract_address=%s AND token_id=%s",
        (CHAIN, contract_address.lower(), token_id),
    )
    return cur.fetchone() is not None


def index_nft(conn, nft: dict, collection_slug: str) -> bool:
    """Compute hashes and upsert one NFT into nft_index. Returns True on success."""
    contract = nft.get("contract", "").lower()
    token_id = str(nft.get("identifier", ""))
    image_url = nft.get("display_image_url") or nft.get("image_url") or ""

    if not contract or not token_id or not image_url:
        return False

    with conn.cursor() as cur:
        if already_indexed(cur, contract, token_id):
            return True  # already done

    image = download_image(image_url)
    if image is None:
        return False

    try:
        phash_bits = compute_phash_bits(image)
        embedding = compute_clip_embedding(image)
    except Exception as exc:
        print(f"    [seeder] hashing failed for {contract}#{token_id}: {exc}")
        return False

    # Build a compact metadata blob from the OpenSea payload
    metadata = {
        "name": nft.get("name"),
        "description": nft.get("description"),
        "traits": nft.get("traits", []),
        "opensea_url": nft.get("opensea_url"),
        "original_image_url": nft.get("original_image_url") or image_url,
    }

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO nft_index
                    (chain, contract_address, token_id, source, collection_slug,
                     image_url, phash, clip_embedding, metadata)
                VALUES (%s, %s, %s, 'opensea_backfill', %s, %s, %s::bit(64), %s::vector, %s)
                ON CONFLICT (chain, contract_address, token_id) DO NOTHING
                """,
                (
                    CHAIN, contract, token_id, collection_slug,
                    image_url, phash_bits, embedding, json.dumps(metadata),
                ),
            )
        conn.commit()
        return True
    except Exception as exc:
        conn.rollback()
        print(f"    [seeder] db insert failed for {contract}#{token_id}: {exc}")
        return False


def seed_collection(conn, contract_address: str, collection_slug: str):
    """Walk all NFTs in a collection via OpenSea and index them."""
    path = f"/chain/{CHAIN}/contract/{contract_address}/nfts"
    cursor = None
    total = 0
    errors = 0
    page = 0

    while True:
        params: dict = {"limit": 200}
        if cursor:
            params["next"] = cursor

        try:
            data = opensea_get(path, params)
            time.sleep(API_DELAY)
        except Exception as exc:
            print(f"  [seeder] API error fetching page {page} of {contract_address}: {exc}")
            break

        nfts = data.get("nfts", [])
        if not nfts:
            break

        for nft in nfts:
            ok = index_nft(conn, nft, collection_slug)
            if ok:
                total += 1
                if total % 50 == 0:
                    print(f"  [seeder]   … {total} indexed from {collection_slug}")
            else:
                errors += 1
                if errors >= MAX_COLLECTION_ERRORS:
                    print(f"  [seeder] too many errors in {collection_slug}, skipping rest")
                    return total

        cursor = data.get("next")
        if not cursor:
            break
        page += 1

    return total


def get_all_collections() -> list[dict]:
    """Fetch all Monad collections from OpenSea that have an image (real art NFTs)."""
    collections = []
    cursor = None
    page = 0

    print("[seeder] fetching Monad collections from OpenSea…")
    while True:
        params: dict = {"chain": CHAIN, "limit": 100}
        if cursor:
            params["next"] = cursor

        try:
            data = opensea_get("/collections", params)
            time.sleep(API_DELAY)
        except Exception as exc:
            print(f"[seeder] error fetching collections page {page}: {exc}")
            break

        batch = data.get("collections", [])
        for col in batch:
            # Skip collections with no image — test deployments, LP tokens, etc.
            if not col.get("image_url"):
                continue
            contracts = col.get("contracts", [])
            for ct in contracts:
                if ct.get("chain") != CHAIN:
                    continue
                addr = ct.get("address", "").lower()
                if not addr:
                    continue
                collections.append({
                    "slug": col["collection"],
                    "name": col.get("name", ""),
                    "address": addr,
                })

        cursor = data.get("next")
        page += 1
        print(f"  [seeder] … page {page}: {len(batch)} collections, {len(collections)} with images so far")

        if not cursor:
            break

    return collections


def main():
    print("[seeder] starting OpenSea Monad back-fill…")

    import warnings
    warnings.filterwarnings("ignore")  # suppress HuggingFace auth warnings

    conn = psycopg2.connect(DATABASE_URL)

    collections = get_all_collections()
    print(f"\n[seeder] found {len(collections)} Monad collections with images to seed\n")

    grand_total = 0
    for i, col in enumerate(collections, 1):
        print(f"[seeder] ({i}/{len(collections)}) {col['name'] or col['slug']} — {col['address']}")
        count = seed_collection(conn, col["address"], col["slug"])
        grand_total += count
        print(f"  [seeder] → {count} NFTs indexed (running total: {grand_total})")

    conn.close()
    print(f"\n[seeder] done. {grand_total} NFTs indexed total.")


if __name__ == "__main__":
    main()
