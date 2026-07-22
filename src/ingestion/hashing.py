"""Shared image hashing / embedding logic used by both the ingestion worker
and the search API, so query-time and index-time hashes are always computed
identically.
"""

import torch
import open_clip
import imagehash
from PIL import Image

_device = "cuda" if torch.cuda.is_available() else "cpu"

# ViT-B/32 is a good default: fast, small, well-tested for this use case.
# Swap for ViT-L/14 if you want higher accuracy at the cost of latency.
_clip_model, _, _clip_preprocess = open_clip.create_model_and_transforms(
    "ViT-B-32", pretrained="openai"
)
_clip_model.to(_device).eval()


def compute_phash_bits(image: Image.Image) -> str:
    """Returns a 64-bit perceptual hash as a '0'/'1' string, ready to cast
    to Postgres BIT(64)."""
    hash_obj = imagehash.phash(image, hash_size=8)  # 8x8 = 64 bits
    return format(int(str(hash_obj), 16), "064b")


def compute_clip_embedding(image: Image.Image) -> list[float]:
    """Returns a 512-dim L2-normalized CLIP embedding as a plain list,
    ready to insert into a pgvector column."""
    tensor = _clip_preprocess(image).unsqueeze(0).to(_device)
    with torch.no_grad():
        embedding = _clip_model.encode_image(tensor)
        embedding = embedding / embedding.norm(dim=-1, keepdim=True)
    return embedding.squeeze(0).cpu().numpy().tolist()


def hamming_distance(bits_a: str, bits_b: str) -> int:
    """Utility for local testing — Postgres does this in-query via `#` (XOR)."""
    return sum(a != b for a, b in zip(bits_a, bits_b))
