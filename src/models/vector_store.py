from functools import lru_cache
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams
from sentence_transformers import SentenceTransformer
from configs.settings import settings

MODEL_NAME = "all-MiniLM-L6-v2"
VECTOR_SIZE = 384

SEED_CLAIMS = [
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
        "claim": "Miracle herbal tea cures viral infections overnight",
        "verdict": "FALSE_HEALTH_CLAIM",
        "source": "Public Health Verification Unit",
    },
]


@lru_cache(maxsize=1)
def get_embedder() -> SentenceTransformer:
    return SentenceTransformer(MODEL_NAME)


def embed_text(text: str) -> list[float]:
    model = get_embedder()
    vector = model.encode(text, normalize_embeddings=True)
    return vector.tolist()


def seed_fact_check_collection() -> None:
    client = QdrantClient(host=settings.qdrant_host, port=settings.qdrant_port)
    collection_name = settings.qdrant_collection

    # Recreate collection to match the 384-dim sentence-transformers vector size
    if client.collection_exists(collection_name=collection_name):
        client.delete_collection(collection_name=collection_name)
    client.create_collection(
        collection_name=collection_name,
        vectors_config=VectorParams(size=VECTOR_SIZE, distance=Distance.COSINE),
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
        for item in SEED_CLAIMS
    ]
    client.upsert(collection_name=collection_name, points=points)
    print(f"Seeded {len(points)} claims into '{collection_name}' using {MODEL_NAME} ({VECTOR_SIZE}-dim).")

    # Quick semantic search sanity check (paraphrased query!)
    query = "Authorities shutting down customer savings accounts immediately"
    resp = client.query_points(
        collection_name=collection_name,
        query=embed_text(query),
        limit=2,
    )
    print(f"\nSanity check query: '{query}'")
    for pt in resp.points:
        print(f"  id={pt.id} | score={pt.score:.4f} | payload={pt.payload}")
    client.close()


if __name__ == "__main__":
    seed_fact_check_collection()
