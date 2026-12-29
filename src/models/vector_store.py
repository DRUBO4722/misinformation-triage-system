import hashlib
import math
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams
from configs.settings import settings

VECTOR_DIM = 128

SEED_FACT_CHECKS = [
    {
        "id": 1,
        "claim": "Central bank froze all bank accounts tonight",
        "verdict": "FALSE",
        "source": "Official Central Bank Notice",
    },
    {
        "id": 2,
        "claim": "Emergency evacuation order issued for northern coastal district within 2 hours",
        "verdict": "UNVERIFIED_RUMOR",
        "source": "Civil Protection Agency",
    },
    {
        "id": 3,
        "claim": "Salt drink cures viral respiratory infection overnight",
        "verdict": "FALSE_HEALTH_CLAIM",
        "source": "Public Health Bulletin",
    },
]


def embed_text(text: str, dim: int = VECTOR_DIM) -> list[float]:
    vec = [0.0] * dim
    tokens = [tok.strip(".,!?:;\"'()").lower() for tok in text.split() if tok.strip()]
    if not tokens:
        return vec
    for tok in tokens:
        digest = hashlib.blake2b(tok.encode("utf-8"), digest_size=16).digest()
        idx = int.from_bytes(digest[:4], "little") % dim
        sign = 1.0 if (digest[4] % 2 == 0) else -1.0
        vec[idx] += sign
    norm = math.sqrt(sum(x * x for x in vec))
    if norm > 0:
        vec = [x / norm for x in vec]
    return vec


def init_and_seed_qdrant() -> list:
    client = QdrantClient(host=settings.qdrant_host, port=settings.qdrant_port)
    collection_name = settings.qdrant_collection

    existing = [c.name for c in client.get_collections().collections]
    if collection_name not in existing:
        client.create_collection(
            collection_name=collection_name,
            vectors_config=VectorParams(size=VECTOR_DIM, distance=Distance.COSINE),
        )

    points = [
        PointStruct(
            id=item["id"],
            vector=embed_text(item["claim"]),
            payload={
                "claim": item["claim"],
                "verdict": item["verdict"],
                "source": item["source"],
            },
        )
        for item in SEED_FACT_CHECKS
    ]
    client.upsert(collection_name=collection_name, points=points)

    query_vec = embed_text("Bank accounts frozen by central bank tonight")
    response = client.query_points(
        collection_name=collection_name,
        query=query_vec,
        limit=2,
    )
    return response.points


if __name__ == "__main__":
    hits = init_and_seed_qdrant()
    for hit in hits:
        print(f"id={hit.id} | score={hit.score:.4f} | payload={hit.payload}")
