"""OpenSea reconciliation backfill.

Not a primary data source — the chain listener is. This just catches anything
the listener might have missed (downtime, dropped websocket messages, or
collections that existed before you started listening).

Run periodically via cron, e.g. hourly:
    0 * * * * cd /path/to/project && python src/reconciliation/opensea_backfill.py
"""

import os
import time

import psycopg2
import requests

DATABASE_URL = os.environ["DATABASE_URL"]
OPENSEA_API_KEY = os.environ["OPENSEA_API_KEY"]
COLLECTION_SLUGS = [s.strip() for s in os.environ.get("OPENSEA_COLLECTION_SLUGS", "").split(",") if s.strip()]

HEADERS = {"accept": "application/json", "x-api-key": OPENSEA_API_KEY}


def backfill_collection(conn, slug: str):
    cursor = None
    total = 0

    while True:
        params = {"limit": 50}
        if cursor:
            params["next"] = cursor

        resp = requests.get(
            f"https://api.opensea.io/api/v2/collection/{slug}/nfts",
            headers=HEADERS,
            params=params,
            timeout=20,
        )
        resp.raise_for_status()
        data = resp.json()

        with conn.cursor() as cur:
            for nft in data.get("nfts", []):
                cur.execute(
                    """
                    INSERT INTO ingestion_queue (chain, contract_address, token_id, source)
                    SELECT %s, %s, %s, 'opensea'
                    WHERE NOT EXISTS (
                        SELECT 1 FROM nft_index
                        WHERE chain = %s AND contract_address = %s AND token_id = %s
                    )
                    """,
                    (
                        nft["chain"],
                        nft["contract"].lower(),
                        str(nft["identifier"]),
                        nft["chain"],
                        nft["contract"].lower(),
                        str(nft["identifier"]),
                    ),
                )
        conn.commit()

        total += len(data.get("nfts", []))
        cursor = data.get("next")
        if not cursor:
            break

        time.sleep(0.25)  # stay comfortably under rate limits

    print(f"[opensea-backfill] checked/queued {total} NFTs from '{slug}'")


def main():
    if not COLLECTION_SLUGS:
        print("[opensea-backfill] no OPENSEA_COLLECTION_SLUGS configured, nothing to do")
        return

    conn = psycopg2.connect(DATABASE_URL)
    for slug in COLLECTION_SLUGS:
        backfill_collection(conn, slug)
    conn.close()


if __name__ == "__main__":
    main()
