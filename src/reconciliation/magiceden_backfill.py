"""Magic Eden reconciliation backfill for Solana.

OpenSea does not support Solana NFTs (Solana on OpenSea is swap-only), so this
is the Solana equivalent of opensea_backfill.py.

Caveat: Magic Eden's public /listings endpoint only returns currently-listed
NFTs, not the full collection. For complete collection coverage on Solana,
prefer the chain listener (Helius webhooks) as the source of truth, and treat
this script as a supplementary signal, not a full backfill.

Run periodically via cron, e.g. hourly.
"""

import os
import time

import psycopg2
import requests

DATABASE_URL = os.environ["DATABASE_URL"]
ME_COLLECTION_SYMBOLS = [s.strip() for s in os.environ.get("MAGICEDEN_COLLECTION_SYMBOLS", "").split(",") if s.strip()]


def backfill_collection(conn, symbol: str):
    offset = 0
    limit = 100
    total = 0

    while True:
        resp = requests.get(
            f"https://api-mainnet.magiceden.dev/v2/collections/{symbol}/listings",
            params={"offset": offset, "limit": limit},
            timeout=20,
        )
        resp.raise_for_status()
        listings = resp.json()

        if not listings:
            break

        with conn.cursor() as cur:
            for item in listings:
                mint_address = item.get("tokenMint")
                if not mint_address:
                    continue
                cur.execute(
                    """
                    INSERT INTO ingestion_queue (chain, contract_address, token_id, source)
                    SELECT 'solana', %s, NULL, 'magiceden'
                    WHERE NOT EXISTS (
                        SELECT 1 FROM nft_index WHERE chain = 'solana' AND contract_address = %s
                    )
                    """,
                    (mint_address, mint_address),
                )
        conn.commit()

        total += len(listings)
        offset += limit
        time.sleep(0.25)

    print(f"[magiceden-backfill] checked/queued {total} listed NFTs from '{symbol}'")


def main():
    if not ME_COLLECTION_SYMBOLS:
        print("[magiceden-backfill] no MAGICEDEN_COLLECTION_SYMBOLS configured, nothing to do")
        return

    conn = psycopg2.connect(DATABASE_URL)
    for symbol in ME_COLLECTION_SYMBOLS:
        backfill_collection(conn, symbol)
    conn.close()


if __name__ == "__main__":
    main()
