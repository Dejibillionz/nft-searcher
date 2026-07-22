"""Search API — the "upload a picture, find the NFT" endpoint.

POST /search with an image file returns ranked matches combining:
  1. pHash Hamming distance  -> catches exact/near-exact matches instantly
  2. CLIP cosine similarity  -> catches cropped/filtered/edited matches

Run with: uvicorn search_api:app --app-dir src/api --host 0.0.0.0 --port 5000
"""

import io
import os
import sys

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, File, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from PIL import Image

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "ingestion"))
from hashing import compute_clip_embedding, compute_phash_bits  # noqa: E402

DATABASE_URL = os.environ["DATABASE_URL"]

# Tune these based on real-world testing against your indexed collections.
PHASH_MATCH_THRESHOLD = int(os.environ.get("PHASH_MATCH_THRESHOLD", "10"))  # out of 64 bits
CLIP_SIMILARITY_THRESHOLD = float(os.environ.get("CLIP_SIMILARITY_THRESHOLD", "0.90"))

app = FastAPI(title="NFT Image Search API")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# Serve the TRACE dashboard at /
_static_dir = os.path.join(os.path.dirname(__file__), "static")
if os.path.isdir(_static_dir):
    app.mount("/static", StaticFiles(directory=_static_dir), name="static")

    @app.get("/")
    async def dashboard():
        return FileResponse(os.path.join(_static_dir, "index.html"))


def get_db():
    return psycopg2.connect(DATABASE_URL)


@app.post("/search")
async def search(file: UploadFile = File(...), limit: int = 10):
    contents = await file.read()
    image = Image.open(io.BytesIO(contents)).convert("RGB")

    phash_bits = compute_phash_bits(image)
    embedding = compute_clip_embedding(image)

    conn = get_db()
    results: dict[tuple, dict] = {}

    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        # --- Fast path: near-exact matches ---
        cur.execute(
            """
            SELECT chain, contract_address, token_id, source, collection_slug,
                   image_url, metadata,
                   length(replace((phash # %s::bit(64))::text, '0', '')) AS hamming_dist
            FROM nft_index
            WHERE phash IS NOT NULL
            ORDER BY hamming_dist ASC
            LIMIT %s
            """,
            (phash_bits, limit),
        )
        for row in cur.fetchall():
            if row["hamming_dist"] <= PHASH_MATCH_THRESHOLD:
                key = (row["chain"], row["contract_address"], row["token_id"])
                results[key] = {
                    **row,
                    "match_type": "exact_or_near_exact",
                    "score": round(1 - row["hamming_dist"] / 64, 4),
                }

        # --- Fallback path: visually similar matches ---
        cur.execute(
            """
            SELECT chain, contract_address, token_id, source, collection_slug,
                   image_url, metadata,
                   1 - (clip_embedding <=> %s::vector) AS similarity
            FROM nft_index
            WHERE clip_embedding IS NOT NULL
            ORDER BY clip_embedding <=> %s::vector
            LIMIT %s
            """,
            (embedding, embedding, limit),
        )
        for row in cur.fetchall():
            key = (row["chain"], row["contract_address"], row["token_id"])
            if key not in results and row["similarity"] >= CLIP_SIMILARITY_THRESHOLD:
                results[key] = {**row, "match_type": "visually_similar", "score": round(row["similarity"], 4)}

    conn.close()

    ranked = sorted(results.values(), key=lambda r: r["score"], reverse=True)
    return {"matches": ranked[:limit], "query_phash": phash_bits}


@app.get("/health")
async def health():
    return {"status": "ok"}
